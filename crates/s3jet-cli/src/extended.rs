use crate::{cmd_cp, cmd_rm, emit, expand_s3_objects, list_all, require_s3, Commands, GlobalOpts};
use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt};
use s3jet_core::{FilterEngine, Result, S3JetError, S3Uri};
use s3jet_engine::TransferEngine;
use s3jet_s3::{xml, CloudFrontClient};
use serde_json::json;
use std::path::PathBuf;

fn body_from_arg(value: Option<&String>) -> Result<Bytes> {
    let value = value.ok_or_else(|| S3JetError::InvalidUri("missing XML/policy document argument".into()))?;
    let path = PathBuf::from(value);
    if path.is_file() {
        Ok(Bytes::from(std::fs::read(path)?))
    } else {
        Ok(Bytes::copy_from_slice(value.as_bytes()))
    }
}

fn print_body(body: &Bytes) {
    println!("{}", String::from_utf8_lossy(body));
}

fn parse_tags(value: Option<&String>) -> Vec<(String, String)> {
    value.map(|v| v.split('&').filter_map(|part| part.split_once('=').map(|(k, v)| (k.to_string(), v.to_string()))).collect()).unwrap_or_default()
}

fn split_uri_and_value(args: &[String], usage: &str) -> Result<(S3Uri, Option<String>)> {
    if let Some(first) = args.first().filter(|v| v.starts_with("s3://")) {
        return Ok((S3Uri::parse(first)?, args.get(1).cloned()));
    }
    if args.len() >= 2 && args[1].starts_with("s3://") {
        return Ok((S3Uri::parse(&args[1])?, Some(args[0].clone())));
    }
    Err(S3JetError::InvalidUri(usage.into()))
}

async fn expanded_or_single(engine: &TransferEngine, uri: &S3Uri, recursive: bool) -> Result<Vec<xml::ObjectInfo>> {
    expand_s3_objects(engine, uri, recursive || uri.key.ends_with('/') || uri.has_wildcard()).await
}

fn cloudfront_client(global: &GlobalOpts, engine: &TransferEngine) -> Result<CloudFrontClient> {
    CloudFrontClient::new(
        global.cf_endpoint_url.clone(),
        engine.client.config.credentials.clone(),
        engine.client.config.no_sign_request,
        &engine.client.config.transport,
    )
}

async fn bucket_subresource_set(engine: &TransferEngine, args: &[String], command: &Commands) -> Result<()> {
    let uri_index = args.iter().position(|x| x.starts_with("s3://")).ok_or_else(|| S3JetError::InvalidUri("command requires s3://bucket".into()))?;
    let uri = S3Uri::parse(&args[uri_index])?;
    let doc = args.iter().enumerate().find(|(i, _)| *i != uri_index).map(|(_, x)| x);
    let (sub, body) = match command {
        Commands::Setpolicy(_) => ("policy", body_from_arg(doc)?),
        Commands::Setcors(_) => ("cors", body_from_arg(doc)?),
        Commands::Setlifecycle(_) => ("lifecycle", body_from_arg(doc)?),
        _ => {
            let body = if let Some(doc) = doc.filter(|x| x.trim_start().starts_with('<') || PathBuf::from(*x).is_file()) {
                body_from_arg(Some(doc))?
            } else {
                Bytes::from(xml::notification_xml(doc.map(String::as_str), args.get(uri_index + 1).map(String::as_str)))
            };
            ("notification", body)
        }
    };
    engine.client.put_bucket_subresource(&uri.bucket, sub, body).await
}


pub(crate) async fn cloudfront_invalidate_uploads(global: &GlobalOpts, engine: &TransferEngine, uploads: &[(String, String)]) -> Result<()> {
    if !global.cf_invalidate || uploads.is_empty() {
        return Ok(());
    }
    let cf = cloudfront_client(global, engine)?;
    let distributions = cf.list_distributions().await?;
    for (bucket, key) in uploads {
        let mut matching = Vec::new();
        for summary in &distributions {
            let detail = cf.get_distribution(&summary.id).await.unwrap_or_default();
            if detail.origins.iter().any(|origin| origin == bucket || origin.starts_with(&format!("{bucket}.")) || origin.contains(&format!("{bucket}.s3"))) {
                matching.push(summary.id.clone());
            }
        }
        if matching.is_empty() && distributions.len() == 1 {
            matching.push(distributions[0].id.clone());
        }
        let mut paths = vec![format!("/{}", key.trim_start_matches('/'))];
        if global.cf_invalidate_default_index {
            paths.push("/index.html".into());
        }
        if !global.cf_no_invalidate_default_index_root {
            paths.push("/".into());
        }
        paths.sort();
        paths.dedup();
        for id in matching {
            cf.create_invalidation(&id, &paths).await?;
        }
    }
    Ok(())
}

pub(crate) async fn cmd_extended(engine: &TransferEngine, command: &Commands, args: &[String], global: &GlobalOpts, filter: &FilterEngine, events: &mut Vec<serde_json::Value>) -> Result<()> {
    match command {
        Commands::La(_) => {
            let buckets = engine.client.list_buckets().await?;
            let mut jobs = FuturesUnordered::new();
            for bucket in buckets {
                let client = engine.client.clone();
                jobs.push(tokio::spawn(async move {
                    list_all(&client, &bucket.name, "").await.map(|objects| (bucket.name, objects))
                }));
            }
            while let Some(job) = jobs.next().await {
                let (bucket, objects) = job.map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))??;
                for obj in objects {
                    if filter.allows(&obj.key) {
                        println!("{} s3://{}/{}", obj.size, bucket, obj.key);
                    }
                }
            }
        }
        Commands::Put(_) => {
            if args.len() < 2 { return Err(S3JetError::InvalidUri("put requires file(s) and s3:// destination".into())); }
            let mut dst = args.last().expect("length checked").clone();
            if args.len() > 2 && dst.starts_with("s3://") && !dst.ends_with('/') {
                dst.push('/');
            }
            let mut uploaded = Vec::new();
            let multiple_sources = args.len() > 2;
            for src in &args[..args.len() - 1] {
                cmd_cp(engine, &[src.clone(), dst.clone()], global, filter).await?;
                if let Ok(uri) = S3Uri::parse(&dst) {
                    let name = PathBuf::from(src).file_name().and_then(|x| x.to_str()).unwrap_or_default().to_string();
                    let key = if multiple_sources || uri.key.ends_with('/') || uri.key.is_empty() { format!("{}{}", uri.key, name) } else { uri.key.clone() };
                    uploaded.push((uri.bucket, key));
                }
                for extra in &global.add_destination {
                    cmd_cp(engine, &[src.clone(), extra.clone()], global, filter).await?;
                    if let Ok(uri) = S3Uri::parse(extra) {
                        let name = PathBuf::from(src).file_name().and_then(|x| x.to_str()).unwrap_or_default().to_string();
                        let key = if uri.key.ends_with('/') || uri.key.is_empty() { format!("{}{}", uri.key, name) } else { uri.key.clone() };
                        uploaded.push((uri.bucket, key));
                    }
                }
            }
            cloudfront_invalidate_uploads(global, engine, &uploaded).await?;
        }
        Commands::Get(_) => {
            if args.is_empty() { return Err(S3JetError::InvalidUri("get requires an s3:// source".into())); }
            let dst = args.get(1).cloned().unwrap_or_else(|| ".".into());
            let dst_path = PathBuf::from(&dst);
            if global.skip_existing && dst_path.is_file() { return Ok(()); }
            cmd_cp(engine, &[args[0].clone(), dst], global, filter).await?;
            if global.delete_after_fetch {
                cmd_rm(engine, std::slice::from_ref(&args[0]), global).await?;
            }
        }
        Commands::Info(_) => {
            let uri = require_s3(args.first(), "info requires an S3 URI")?;
            if uri.key.is_empty() {
                let versioning = engine.client.get_bucket_versioning(&uri.bucket).await.unwrap_or_else(|_| "unknown".into());
                println!("Bucket: s3://{}\nVersioning: {}", uri.bucket, versioning);
                if let Ok(x) = engine.client.get_bucket_subresource(&uri.bucket, "location").await {
                    println!("Location: {}", xml::parse_location(&String::from_utf8_lossy(&x)).unwrap_or_else(|_| String::from_utf8_lossy(&x).to_string()));
                }
                for sub in ["policy", "cors", "acl", "lifecycle", "website", "logging", "notification", "tagging", "ownershipControls", "publicAccessBlock"] {
                    if let Ok(body) = engine.client.get_bucket_subresource(&uri.bucket, sub).await {
                        println!("{sub}: {}", String::from_utf8_lossy(&body));
                    }
                }
            } else {
                let h = engine.client.head_object(&uri.bucket, &uri.key, uri.version_id.as_deref()).await?;
                println!("Key: s3://{}/{}", uri.bucket, uri.key);
                println!("Size: {}\nETag: {}\nLastModified: {}\nContentType: {}\nStorageClass: STANDARD\nVersionId: {}", h.size, h.etag.unwrap_or_default(), h.last_modified.unwrap_or_default(), h.content_type.unwrap_or_default(), h.version_id.unwrap_or_default());
                for (k, v) in h.metadata { println!("x-amz-meta-{k}: {v}"); }
                if let Ok(x) = engine.client.get_object_subresource(&uri.bucket, &uri.key, "legalhold", uri.version_id.as_deref()).await { println!("LegalHold: {}", String::from_utf8_lossy(&x)); }
                if let Ok(x) = engine.client.get_object_subresource(&uri.bucket, &uri.key, "retention", uri.version_id.as_deref()).await { println!("Retention: {}", String::from_utf8_lossy(&x)); }
            }
        }
        Commands::Modify(_) => {
            let uri = require_s3(args.first(), "modify requires an S3 object URI")?;
            let objects = expanded_or_single(engine, &uri, global.recursive).await?;
            for obj in objects.into_iter().filter(|o| filter.allows(&o.key)) {
                let mut options = engine.opts.object_options.clone();
                if options.metadata_directive.is_none() {
                    options.metadata_directive = Some("REPLACE".into());
                }
                if !global.remove_header.is_empty() {
                    let head = engine.client.head_object(&uri.bucket, &obj.key, obj.version_id.as_deref()).await?;
                    let remove: Vec<String> = global.remove_header.iter().map(|x| x.trim_start_matches("x-amz-meta-").to_ascii_lowercase()).collect();
                    options.metadata.extend(head.metadata.into_iter().filter(|(k, _)| !remove.iter().any(|r| r == k)));
                }
                engine.client.copy_object_with_options(&uri.bucket, &obj.key, &uri.bucket, &obj.key, &options).await?;
                emit(global, events, "modify", &format!("s3://{}/{}", uri.bucket, obj.key));
            }
        }
        Commands::Restore(_) => {
            let uri = require_s3(args.first(), "restore requires an S3 object URI")?;
            let body = Bytes::from(xml::restore_request_xml(global.restore_days.unwrap_or(1), global.restore_priority.as_deref().unwrap_or("standard")));
            let objects = expanded_or_single(engine, &uri, global.recursive).await?;
            for obj in objects.into_iter().filter(|o| filter.allows(&o.key)) {
                engine.client.post_object_subresource(&uri.bucket, &obj.key, "restore", body.clone(), obj.version_id.as_deref()).await?;
                emit(global, events, "restore", &format!("s3://{}/{}", uri.bucket, obj.key));
            }
        }
        Commands::Fixbucket(_) => {
            let uri = require_s3(args.first(), "fixbucket requires s3://bucket[/prefix]")?;
            let objects = expand_s3_objects(engine, &uri, true).await?;
            for obj in objects {
                let fixed: String = obj.key.chars().map(|c| if c.is_control() { '_' } else { c }).collect();
                if fixed != obj.key {
                    engine.client.copy_object(&uri.bucket, &obj.key, &uri.bucket, &fixed).await?;
                    engine.client.delete_object(&uri.bucket, &obj.key, obj.version_id.as_deref()).await?;
                    emit(global, events, "fixbucket", &format!("{} -> {}", obj.key, fixed));
                }
            }
        }
        Commands::Setacl(_) => {
            let uri = require_s3(args.first(), "setacl requires an S3 URI")?;
            let canned = if global.acl_public { Some("public-read") } else if global.acl_private { Some("private") } else { global.acl.as_deref() };
            let grants: Vec<(String, String)> = global.acl_grant.iter().filter_map(|x| x.split_once(':').map(|(a,b)| (a.to_string(),b.to_string()))).collect();
            let body = (!grants.is_empty()).then(|| Bytes::from(xml::acl_xml(&grants)));
            if uri.key.is_empty() {
                engine.client.put_bucket_acl(&uri.bucket, canned, body).await?;
            } else {
                let objects = expanded_or_single(engine, &uri, global.recursive).await?;
                for obj in objects {
                    engine.client.put_object_acl(&uri.bucket, &obj.key, canned, body.clone()).await?;
                }
            }
        }
        Commands::Setversioning(_) => {
            let (uri, value) = split_uri_and_value(args, "setversioning requires s3://bucket enable|disable")?;
            let enabled = value.as_deref().is_some_and(|v| matches!(v, "enable" | "enabled" | "on" | "true"));
            engine.client.put_bucket_versioning(&uri.bucket, enabled).await?;
        }
        Commands::Setownership(_) => {
            let (uri, value) = split_uri_and_value(args, "setownership requires s3://bucket RULE")?;
            let rule = value.ok_or_else(|| S3JetError::InvalidUri("missing ownership rule".into()))?;
            engine.client.put_bucket_subresource(&uri.bucket, "ownershipControls", Bytes::from(xml::ownership_xml(&rule))).await?;
        }
        Commands::Setblockpublicaccess(_) => {
            let (uri, value) = split_uri_and_value(args, "setblockpublicaccess requires s3://bucket flags")?;
            let flags = value.unwrap_or_else(|| "BlockPublicAcls,IgnorePublicAcls,BlockPublicPolicy,RestrictPublicBuckets".into());
            let has = |name: &str| flags.split(',').any(|x| x.trim().eq_ignore_ascii_case(name));
            let cfg = xml::PublicAccessBlockConfig { block_public_acls: has("BlockPublicAcls"), ignore_public_acls: has("IgnorePublicAcls"), block_public_policy: has("BlockPublicPolicy"), restrict_public_buckets: has("RestrictPublicBuckets") };
            engine.client.put_bucket_subresource(&uri.bucket, "publicAccessBlock", Bytes::from(xml::public_access_block_xml(&cfg))).await?;
        }
        Commands::Setobjectlegalhold(_) => {
            let (uri, value) = split_uri_and_value(args, "setobjectlegalhold requires ON|OFF s3://bucket/key")?;
            let on = value.as_deref().is_some_and(|v| v.eq_ignore_ascii_case("on"));
            engine.client.put_object_subresource(&uri.bucket, &uri.key, "legalhold", Bytes::from(xml::legal_hold_xml(on)), uri.version_id.as_deref(), vec![]).await?;
        }
        Commands::Setobjectretention(_) => {
            if args.len() < 3 { return Err(S3JetError::InvalidUri("setobjectretention requires MODE DATE s3://bucket/key".into())); }
            let uri = S3Uri::parse(args.iter().find(|x| x.starts_with("s3://")).ok_or_else(|| S3JetError::InvalidUri("missing S3 URI".into()))?.as_str())?;
            let headers = if global.bypass_governance { vec![("x-amz-bypass-governance-retention".into(), "true".into())] } else { vec![] };
            engine.client.put_object_subresource(&uri.bucket, &uri.key, "retention", Bytes::from(xml::retention_xml(&args[0], &args[1])), uri.version_id.as_deref(), headers).await?;
        }
        Commands::Setpolicy(_) | Commands::Setcors(_) | Commands::Setlifecycle(_) | Commands::Setnotification(_) => bucket_subresource_set(engine, args, command).await?,
        Commands::Getpolicy(_) | Commands::Getcors(_) | Commands::Getlifecycle(_) | Commands::Getnotification(_) | Commands::Gettagging(_) => {
            let uri = require_s3(args.first(), "command requires an S3 URI")?;
            let sub = match command { Commands::Getpolicy(_) => "policy", Commands::Getcors(_) => "cors", Commands::Getlifecycle(_) => "lifecycle", Commands::Getnotification(_) => "notification", _ => "tagging" };
            let body = if uri.key.is_empty() || !matches!(command, Commands::Gettagging(_)) { engine.client.get_bucket_subresource(&uri.bucket, sub).await? } else { engine.client.get_object_subresource(&uri.bucket, &uri.key, sub, uri.version_id.as_deref()).await? };
            print_body(&body);
        }
        Commands::Delpolicy(_) | Commands::Delcors(_) | Commands::Dellifecycle(_) | Commands::Delnotification(_) | Commands::Deltagging(_) => {
            let uri = require_s3(args.first(), "command requires an S3 URI")?;
            let sub = match command { Commands::Delpolicy(_) => "policy", Commands::Delcors(_) => "cors", Commands::Dellifecycle(_) => "lifecycle", Commands::Delnotification(_) => "notification", _ => "tagging" };
            if uri.key.is_empty() || !matches!(command, Commands::Deltagging(_)) {
                engine.client.delete_bucket_subresource(&uri.bucket, sub).await?;
            } else {
                engine.client.delete_object_subresource(&uri.bucket, &uri.key, sub, uri.version_id.as_deref()).await?;
            }
        }
        Commands::Payer(_) => {
            let uri = require_s3(args.first(), "payer requires s3://bucket")?;
            if args.get(1).is_some() || global.requester_pays {
                let requester = global.requester_pays || args.get(1).is_some_and(|v| matches!(v.as_str(), "requester" | "enable" | "RequesterPays"));
                engine.client.put_bucket_subresource(&uri.bucket, "requestPayment", Bytes::from(xml::request_payment_xml(requester))).await?;
            } else {
                print_body(&engine.client.get_bucket_subresource(&uri.bucket, "requestPayment").await?);
            }
        }
        Commands::Accesslog(_) => {
            let uri = require_s3(args.first(), "accesslog requires s3://bucket")?;
            if global.no_access_logging {
                engine.client.put_bucket_subresource(&uri.bucket, "logging", Bytes::from(xml::logging_xml(None, None))).await?;
            } else if global.access_logging_target_bucket.is_some() || global.access_logging_target_prefix.is_some() {
                engine.client.put_bucket_subresource(&uri.bucket, "logging", Bytes::from(xml::logging_xml(global.access_logging_target_bucket.as_deref(), global.access_logging_target_prefix.as_deref()))).await?;
            } else {
                print_body(&engine.client.get_bucket_subresource(&uri.bucket, "logging").await?);
            }
        }
        Commands::Settagging(_) => {
            let uri = require_s3(args.first(), "settagging requires an S3 URI")?;
            let tags = parse_tags(args.get(1).or_else(|| args.first().filter(|x| x.contains('='))));
            let body = Bytes::from(xml::tagging_xml(&tags));
            if uri.key.is_empty() { engine.client.put_bucket_subresource(&uri.bucket, "tagging", body).await?; }
            else { engine.client.put_object_subresource(&uri.bucket, &uri.key, "tagging", body, uri.version_id.as_deref(), vec![]).await?; }
        }
        Commands::Expire(_) => {
            let uri = require_s3(args.first(), "expire requires s3://bucket")?;
            let prefix = global.expiry_prefix.as_deref().or(args.get(1).map(String::as_str));
            engine.client.put_bucket_subresource(&uri.bucket, "lifecycle", Bytes::from(xml::lifecycle_xml(global.expiry_date.as_deref(), global.expiry_days, prefix))).await?;
        }
        Commands::Multipart(_) => {
            let uri = require_s3(args.first(), "multipart requires s3://bucket")?;
            for u in engine.client.list_multipart_uploads(&uri.bucket).await? {
                println!("{} s3://{}/{}", u.upload_id, uri.bucket, u.key);
            }
        }
        Commands::Listmp(_) => {
            if args.len() < 2 { return Err(S3JetError::InvalidUri("listmp requires s3://bucket/key upload-id".into())); }
            let uri = require_s3(args.first(), "listmp requires an S3 object URI")?;
            let out = engine.client.list_parts(&uri.bucket, &uri.key, &args[1]).await?;
            for p in out.parts { println!("{} {} {}", p.part_number, p.size, p.etag); }
        }
        Commands::Abortmp(_) => {
            if args.len() < 2 { return Err(S3JetError::InvalidUri("abortmp requires s3://bucket/key upload-id".into())); }
            let uri = require_s3(args.first(), "abortmp requires an S3 object URI")?;
            engine.client.abort_multipart_upload(&uri.bucket, &uri.key, &args[1]).await?;
        }
        Commands::Sign(_) => {
            let value = args.first().ok_or_else(|| S3JetError::InvalidUri("sign requires a string".into()))?;
            let creds = engine.client.config.credentials.as_ref().ok_or_else(|| S3JetError::Auth("no credentials available".into()))?;
            println!("{}", s3jet_s3::signer::sign_v2_string(&creds.secret_access_key, value));
        }
        Commands::Signurl(_) => {
            if args.len() < 2 { return Err(S3JetError::InvalidUri("signurl requires s3://bucket/key expiry".into())); }
            let uri = require_s3(args.first(), "signurl requires an S3 object URI")?;
            let expiry = &args[1];
            let epoch_mode = expiry.parse::<u64>().is_ok() && !expiry.starts_with('+');
            let value = expiry.trim_start_matches('+').parse::<u64>().map_err(|_| S3JetError::InvalidUri("invalid signurl expiry".into()))?;
            println!("{}", engine.client.presign_with_query("GET", &uri.bucket, &uri.key, value, &[], epoch_mode)?);
        }
        Commands::WsCreate(_) => {
            let uri = require_s3(args.first(), "ws-create requires s3://bucket")?;
            engine.client.put_bucket_subresource(&uri.bucket, "website", Bytes::from(xml::website_xml(global.ws_index.as_deref().or(Some("index.html")), global.ws_error.as_deref()))).await?;
        }
        Commands::WsDelete(_) => {
            let uri = require_s3(args.first(), "ws-delete requires s3://bucket")?;
            engine.client.delete_bucket_subresource(&uri.bucket, "website").await?;
        }
        Commands::WsInfo(_) => {
            let uri = require_s3(args.first(), "ws-info requires s3://bucket")?;
            print_body(&engine.client.get_bucket_subresource(&uri.bucket, "website").await?);
        }
        Commands::Cflist(_) => {
            for d in cloudfront_client(global, engine)?.list_distributions().await? {
                println!("{} {} {} {}", d.id, d.status.unwrap_or_default(), d.domain_name.unwrap_or_default(), d.comment.unwrap_or_default());
            }
        }
        Commands::Cfinfo(_) => {
            let id = args.first().ok_or_else(|| S3JetError::InvalidUri("cfinfo requires distribution id".into()))?;
            let d = cloudfront_client(global, engine)?.get_distribution(id).await?;
            println!("{}", serde_json::to_string_pretty(&json!({"id":d.id,"status":d.status,"enabled":d.enabled,"domain_name":d.domain_name,"comment":d.comment,"default_root_object":d.default_root_object,"aliases":d.aliases,"origins":d.origins})).unwrap_or_default());
        }
        Commands::Cfcreate(_) => {
            let origin = args.first().cloned().unwrap_or_else(|| "example.s3.amazonaws.com".into());
            let body = xml::cloudfront_distribution_config_xml(!global.disable, global.cf_comment.as_deref(), global.cf_default_root_object.as_deref(), &global.cf_add_cname, &origin);
            let d = cloudfront_client(global, engine)?.create_distribution(body).await?;
            println!("{} {}", d.id, d.domain_name.unwrap_or_default());
        }
        Commands::Cfdelete(_) => {
            let id = args.first().ok_or_else(|| S3JetError::InvalidUri("cfdelete requires distribution id".into()))?;
            let cf = cloudfront_client(global, engine)?;
            let d = cf.get_distribution(id).await?;
            cf.delete_distribution(id, d.etag.as_deref()).await?;
        }
        Commands::Cfmodify(_) => {
            let id = args.first().ok_or_else(|| S3JetError::InvalidUri("cfmodify requires distribution id".into()))?;
            let cf = cloudfront_client(global, engine)?;
            let d = cf.get_distribution(id).await?;
            let enabled = if global.enable { true } else if global.disable { false } else { d.enabled };
            let mut aliases = d.aliases.clone();
            aliases.extend(global.cf_add_cname.clone());
            aliases.retain(|x| !global.cf_remove_cname.contains(x));
            let origin = d.origins.first().cloned().unwrap_or_else(|| "example.s3.amazonaws.com".into());
            let body = xml::cloudfront_distribution_config_xml(enabled, global.cf_comment.as_deref().or(d.comment.as_deref()), global.cf_default_root_object.as_deref().or(d.default_root_object.as_deref()), &aliases, &origin);
            cf.update_distribution(id, d.etag.as_deref(), body).await?;
        }
        Commands::Cfinval(_) => {
            let id = args.first().ok_or_else(|| S3JetError::InvalidUri("cfinval requires distribution id".into()))?;
            let paths: Vec<String> = if args.len() > 1 { args[1..].to_vec() } else { vec!["/*".into()] };
            let inv = cloudfront_client(global, engine)?.create_invalidation(id, &paths).await?;
            println!("{} {}", inv.id, inv.status.unwrap_or_default());
        }
        Commands::Cfinvalinfo(_) => {
            if args.len() < 2 { return Err(S3JetError::InvalidUri("cfinvalinfo requires distribution id and invalidation id".into())); }
            let inv = cloudfront_client(global, engine)?.get_invalidation(&args[0], &args[1]).await?;
            println!("{} {} {}", inv.id, inv.status.unwrap_or_default(), inv.paths.join(","));
        }
        _ => return Err(S3JetError::InvalidUri("unimplemented command".into())),
    }
    Ok(())
}

pub(crate) fn parse_go_duration(v: &str) -> Option<u64> {
    let lower = v.trim().to_ascii_lowercase();
    if lower.is_empty() { return None; }
    let split = lower.find(|c: char| c.is_ascii_alphabetic()).unwrap_or(lower.len());
    let (num, unit) = lower.split_at(split);
    let n: f64 = num.parse().ok()?;
    let mult = match unit { "" | "s" => 1.0, "ms" => 0.001, "m" => 60.0, "h" => 3600.0, "d" => 86400.0, _ => return None };
    Some((n * mult).max(1.0) as u64)
}
