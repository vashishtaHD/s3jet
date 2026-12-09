use quick_xml::Reader;
use quick_xml::escape::resolve_predefined_entity;
use quick_xml::events::Event;
use s3jet_core::{Result, S3JetError};

#[derive(Debug, Clone, Default)]
pub struct BucketInfo {
    pub name: String,
    pub creation_date: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct ObjectInfo {
    pub key: String,
    pub last_modified: Option<String>,
    pub etag: Option<String>,
    pub size: u64,
    pub storage_class: Option<String>,
    pub version_id: Option<String>,
    pub is_latest: bool,
}

#[derive(Debug, Clone, Default)]
pub struct ListObjectsResult {
    pub objects: Vec<ObjectInfo>,
    pub common_prefixes: Vec<String>,
    pub next_continuation_token: Option<String>,
    pub next_marker: Option<String>,
    pub next_version_id_marker: Option<String>,
    pub is_truncated: bool,
}

#[derive(Debug, Clone, Default)]
pub struct CopyResult {
    pub etag: String,
    pub last_modified: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct DeletedObject {
    pub key: String,
    pub version_id: Option<String>,
    pub delete_marker: bool,
}

#[derive(Debug, Clone, Default)]
pub struct DeleteError {
    pub key: String,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, Default)]
pub struct DeleteObjectsResult {
    pub deleted: Vec<DeletedObject>,
    pub errors: Vec<DeleteError>,
}

#[derive(Debug, Clone, Default)]
pub struct PartInfo {
    pub part_number: u32,
    pub etag: String,
    pub size: u64,
    pub last_modified: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct ListPartsResult {
    pub parts: Vec<PartInfo>,
    pub next_part_number_marker: Option<u32>,
    pub is_truncated: bool,
}

#[derive(Debug, Clone, Default)]
pub struct MultipartUploadInfo {
    pub key: String,
    pub upload_id: String,
    pub initiated: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct S3ErrorXml {
    pub code: String,
    pub message: String,
    pub resource: Option<String>,
    pub request_id: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct WebsiteConfig {
    pub index: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct LoggingConfig {
    pub target_bucket: Option<String>,
    pub target_prefix: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct RetentionConfig {
    pub mode: String,
    pub retain_until_date: String,
}

#[derive(Debug, Clone, Default)]
pub struct PublicAccessBlockConfig {
    pub block_public_acls: bool,
    pub ignore_public_acls: bool,
    pub block_public_policy: bool,
    pub restrict_public_buckets: bool,
}

#[derive(Debug, Clone, Default)]
pub struct CloudFrontDistributionSummary {
    pub id: String,
    pub arn: Option<String>,
    pub status: Option<String>,
    pub enabled: bool,
    pub domain_name: Option<String>,
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct CloudFrontDistribution {
    pub id: String,
    pub status: Option<String>,
    pub enabled: bool,
    pub domain_name: Option<String>,
    pub comment: Option<String>,
    pub default_root_object: Option<String>,
    pub aliases: Vec<String>,
    pub origins: Vec<String>,
    pub etag: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct CloudFrontInvalidation {
    pub id: String,
    pub status: Option<String>,
    pub paths: Vec<String>,
}

#[derive(Debug, Clone)]
struct XmlNode {
    name: String,
    text: String,
    children: Vec<XmlNode>,
}

impl XmlNode {
    fn new(name: &str) -> Self {
        Self { name: local_name(name).to_string(), text: String::new(), children: Vec::new() }
    }

    fn children_named(&self, name: &str) -> impl Iterator<Item = &XmlNode> {
        self.children.iter().filter(move |n| n.name == name)
    }

    fn child(&self, name: &str) -> Option<&XmlNode> {
        self.children.iter().find(|n| n.name == name)
    }

    fn child_text(&self, name: &str) -> Option<String> {
        self.child(name).map(|n| n.text.clone()).filter(|s| !s.is_empty())
    }

    fn own_text(&self) -> String {
        self.text.clone()
    }
}

fn local_name(name: &str) -> &str {
    name.rsplit(':').next().unwrap_or(name)
}

fn event_name(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn parse_document(xml: &str) -> Result<XmlNode> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(false);
    let mut buf = Vec::new();
    let mut stack: Vec<XmlNode> = Vec::new();
    let mut root: Option<XmlNode> = None;
    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                stack.push(XmlNode::new(&event_name(e.name().as_ref())));
            }
            Ok(Event::Empty(e)) => {
                let node = XmlNode::new(&event_name(e.name().as_ref()));
                if let Some(parent) = stack.last_mut() {
                    parent.children.push(node);
                } else if root.is_none() {
                    root = Some(node);
                }
            }
            Ok(Event::Text(e)) => {
                let decoded = e.xml_content().map_err(|err| S3JetError::Xml(err.to_string()))?;
                if let Some(node) = stack.last_mut() {
                    node.text.push_str(&decoded);
                }
            }
            Ok(Event::GeneralRef(e)) => {
                if let Some(node) = stack.last_mut() {
                    if let Some(ch) = e.resolve_char_ref().map_err(|err| S3JetError::Xml(err.to_string()))? {
                        node.text.push(ch);
                    } else {
                        let name = e.decode().map_err(|err| S3JetError::Xml(err.to_string()))?;
                        let resolved = resolve_predefined_entity(&name).ok_or_else(|| S3JetError::Xml(format!("unknown XML entity &{name};")))?;
                        node.text.push_str(resolved);
                    }
                }
            }
            Ok(Event::CData(e)) => {
                if let Some(node) = stack.last_mut() {
                    node.text.push_str(&String::from_utf8_lossy(&e));
                }
            }
            Ok(Event::End(e)) => {
                let end_name = local_name(&event_name(e.name().as_ref())).to_string();
                if let Some(node) = stack.pop() {
                    if node.name != end_name {
                        return Err(S3JetError::Xml(format!("mismatched XML closing tag {} for {}", end_name, node.name)));
                    }
                    if let Some(parent) = stack.last_mut() {
                        parent.children.push(node);
                    } else {
                        if root.is_some() {
                            return Err(S3JetError::Xml("multiple XML root elements".into()));
                        }
                        root = Some(node);
                    }
                }
            }
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(e) => return Err(S3JetError::Xml(e.to_string())),
        }
        buf.clear();
    }
    if !stack.is_empty() {
        return Err(S3JetError::Xml("unclosed XML element".into()));
    }
    root.ok_or_else(|| S3JetError::Xml("empty XML document".into()))
}

fn bool_text(node: &XmlNode, name: &str) -> bool {
    node.child_text(name).is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
}

fn u64_text(node: &XmlNode, name: &str) -> u64 {
    node.child_text(name).and_then(|v| v.trim().parse().ok()).unwrap_or(0)
}

fn find_descendant<'a>(node: &'a XmlNode, name: &str) -> Option<&'a XmlNode> {
    if node.name == name {
        return Some(node);
    }
    node.children.iter().find_map(|child| find_descendant(child, name))
}

pub fn parse_error(xml: &str) -> Option<S3ErrorXml> {
    let root = parse_document(xml).ok()?;
    let error = if root.name == "Error" { &root } else { find_descendant(&root, "Error")? };
    Some(S3ErrorXml {
        code: error.child_text("Code").unwrap_or_else(|| "Unknown".into()),
        message: error.child_text("Message").unwrap_or_default(),
        resource: error.child_text("Resource"),
        request_id: error.child_text("RequestId"),
    })
}

pub fn ensure_no_embedded_error(xml: &str) -> Result<()> {
    if let Some(e) = parse_error(xml) {
        Err(S3JetError::s3(e.code, e.message, 200))
    } else {
        Ok(())
    }
}

pub fn parse_list_buckets(xml: &str) -> Result<Vec<BucketInfo>> {
    let root = parse_document(xml)?;
    let mut out = Vec::new();
    if let Some(buckets) = root.child("Buckets") {
        for b in buckets.children_named("Bucket") {
            out.push(BucketInfo {
                name: b.child_text("Name").unwrap_or_default(),
                creation_date: b.child_text("CreationDate"),
            });
        }
    }
    Ok(out)
}

fn parse_object(node: &XmlNode, versions: bool) -> ObjectInfo {
    ObjectInfo {
        key: node.child_text("Key").unwrap_or_default(),
        last_modified: node.child_text("LastModified"),
        etag: node.child_text("ETag").map(|e| e.trim_matches('"').to_string()),
        size: u64_text(node, "Size"),
        storage_class: node.child_text("StorageClass"),
        version_id: if versions { node.child_text("VersionId") } else { None },
        is_latest: bool_text(node, "IsLatest"),
    }
}


fn push_ref_text(node_text: &mut String, e: &quick_xml::events::BytesRef<'_>) -> Result<()> {
    if let Some(ch) = e.resolve_char_ref().map_err(|err| S3JetError::Xml(err.to_string()))? {
        node_text.push(ch);
    } else {
        let name = e.decode().map_err(|err| S3JetError::Xml(err.to_string()))?;
        let resolved = resolve_predefined_entity(&name).ok_or_else(|| S3JetError::Xml(format!("unknown XML entity &{name};")))?;
        node_text.push_str(resolved);
    }
    Ok(())
}

fn streaming_list_objects(xml_text: &str, expected_root: &str) -> Result<ListObjectsResult> {
    let mut reader = Reader::from_str(xml_text);
    reader.config_mut().trim_text(false);
    let mut buf = Vec::new();
    let mut path: Vec<String> = Vec::new();
    let mut text = String::new();
    let mut out = ListObjectsResult::default();
    let mut current: Option<ObjectInfo> = None;
    let mut in_prefix = false;
    let mut root_name: Option<String> = None;
    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let name = local_name(&event_name(e.name().as_ref())).to_string();
                path.push(name.clone());
                if path.len() == 1 {
                    root_name = Some(name.clone());
                    if name != expected_root {
                        return Err(S3JetError::Xml(format!("unexpected list objects root {name}, expected {expected_root}")));
                    }
                }
                text.clear();
                if path.len() == 2 && path[1] == "Contents" {
                    current = Some(ObjectInfo::default());
                } else if path.len() == 2 && path[1] == "CommonPrefixes" {
                    in_prefix = true;
                }
            }
            Ok(Event::Empty(e)) => {
                let name = local_name(&event_name(e.name().as_ref())).to_string();
                if path.len() == 1 && name == "IsTruncated" {
                    out.is_truncated = false;
                }
            }
            Ok(Event::Text(e)) => {
                text.push_str(&e.xml_content().map_err(|err| S3JetError::Xml(err.to_string()))?);
            }
            Ok(Event::GeneralRef(e)) => push_ref_text(&mut text, &e)?,
            Ok(Event::CData(e)) => text.push_str(&String::from_utf8_lossy(&e)),
            Ok(Event::End(e)) => {
                let name = local_name(&event_name(e.name().as_ref())).to_string();
                let value = text.as_str();
                let scalar = value.trim();
                if let Some(obj) = current.as_mut() {
                    match name.as_str() {
                        "Key" => obj.key = value.to_string(),
                        "LastModified" => obj.last_modified = Some(value.to_string()),
                        "ETag" => obj.etag = Some(value.trim_matches('"').to_string()),
                        "Size" => obj.size = scalar.parse().unwrap_or(0),
                        "StorageClass" => obj.storage_class = Some(value.to_string()),
                        _ => {}
                    }
                } else if in_prefix && name == "Prefix" {
                    out.common_prefixes.push(value.to_string());
                } else if path.len() == 2 {
                    match name.as_str() {
                        "NextContinuationToken" => out.next_continuation_token = (!value.is_empty()).then(|| value.to_string()),
                        "NextMarker" => out.next_marker = (!value.is_empty()).then(|| value.to_string()),
                        "IsTruncated" => out.is_truncated = matches!(scalar.to_ascii_lowercase().as_str(), "true" | "1"),
                        _ => {}
                    }
                }
                if name == "Contents" {
                    if let Some(obj) = current.take() {
                        out.objects.push(obj);
                    }
                } else if name == "CommonPrefixes" {
                    in_prefix = false;
                }
                if path.last().is_some_and(|x| x == &name) { path.pop(); }
                text.clear();
            }
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(e) => return Err(S3JetError::Xml(e.to_string())),
        }
        buf.clear();
    }
    if current.is_some() || !path.is_empty() {
        return Err(S3JetError::Xml("unterminated list objects XML".into()));
    }
    if root_name.as_deref() != Some(expected_root) {
        return Err(S3JetError::Xml(format!("missing list objects root {expected_root}")));
    }
    Ok(out)
}

fn streaming_delete_objects(xml_text: &str) -> Result<DeleteObjectsResult> {
    let mut reader = Reader::from_str(xml_text);
    reader.config_mut().trim_text(false);
    let mut buf = Vec::new();
    let mut path: Vec<String> = Vec::new();
    let mut text = String::new();
    let mut out = DeleteObjectsResult::default();
    let mut deleted: Option<DeletedObject> = None;
    let mut error: Option<DeleteError> = None;
    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let name = local_name(&event_name(e.name().as_ref())).to_string();
                path.push(name.clone());
                text.clear();
                if path.len() == 2 && path[1] == "Deleted" { deleted = Some(DeletedObject::default()); }
                if path.len() == 2 && path[1] == "Error" { error = Some(DeleteError::default()); }
            }
            Ok(Event::Text(e)) => text.push_str(&e.xml_content().map_err(|err| S3JetError::Xml(err.to_string()))?),
            Ok(Event::GeneralRef(e)) => push_ref_text(&mut text, &e)?,
            Ok(Event::CData(e)) => text.push_str(&String::from_utf8_lossy(&e)),
            Ok(Event::End(e)) => {
                let name = local_name(&event_name(e.name().as_ref())).to_string();
                let value = text.as_str();
                let scalar = value.trim();
                if let Some(item) = deleted.as_mut() {
                    match name.as_str() {
                        "Key" => item.key = value.to_string(),
                        "VersionId" => item.version_id = (!value.is_empty()).then(|| value.to_string()),
                        "DeleteMarker" => item.delete_marker = matches!(scalar.to_ascii_lowercase().as_str(), "true" | "1"),
                        _ => {}
                    }
                } else if let Some(item) = error.as_mut() {
                    match name.as_str() {
                        "Key" => item.key = value.to_string(),
                        "Code" => item.code = value.to_string(),
                        "Message" => item.message = value.to_string(),
                        _ => {}
                    }
                }
                if name == "Deleted" {
                    if let Some(item) = deleted.take() { out.deleted.push(item); }
                } else if name == "Error" {
                    if let Some(item) = error.take() { out.errors.push(item); }
                }
                if path.last().is_some_and(|x| x == &name) { path.pop(); }
                text.clear();
            }
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(e) => return Err(S3JetError::Xml(e.to_string())),
        }
        buf.clear();
    }
    if deleted.is_some() || error.is_some() || !path.is_empty() {
        return Err(S3JetError::Xml("unterminated delete objects XML".into()));
    }
    Ok(out)
}

pub fn parse_list_objects(xml: &str) -> Result<ListObjectsResult> {
    streaming_list_objects(xml, "ListBucketResult")
}

pub fn parse_list_object_versions(xml: &str) -> Result<ListObjectsResult> {
    let root = parse_document(xml)?;
    if root.name != "ListVersionsResult" {
        return Err(S3JetError::Xml(format!("unexpected list versions root {}, expected ListVersionsResult", root.name)));
    }
    let mut out = ListObjectsResult {
        next_marker: root.child_text("NextKeyMarker"),
        next_version_id_marker: root.child_text("NextVersionIdMarker"),
        is_truncated: bool_text(&root, "IsTruncated"),
        ..ListObjectsResult::default()
    };
    for c in root.children_named("Version") {
        out.objects.push(parse_object(c, true));
    }
    for c in root.children_named("DeleteMarker") {
        let mut o = parse_object(c, true);
        o.size = 0;
        out.objects.push(o);
    }
    Ok(out)
}

pub fn parse_initiate_multipart(xml: &str) -> Result<String> {
    parse_document(xml)?
        .child_text("UploadId")
        .ok_or_else(|| S3JetError::Xml("missing UploadId".into()))
}

fn parse_copy_result(xml: &str) -> Result<CopyResult> {
    let root = parse_document(xml)?;
    if root.name == "Error" || find_descendant(&root, "Error").is_some() {
        ensure_no_embedded_error(xml)?;
    }
    Ok(CopyResult {
        etag: root.child_text("ETag").unwrap_or_default().trim_matches('"').into(),
        last_modified: root.child_text("LastModified"),
    })
}

pub fn parse_complete_multipart(xml: &str) -> Result<CopyResult> {
    parse_copy_result(xml)
}

pub fn parse_copy_object(xml: &str) -> Result<CopyResult> {
    parse_copy_result(xml)
}

pub fn parse_delete_objects(xml: &str) -> Result<DeleteObjectsResult> {
    streaming_delete_objects(xml)
}

pub fn parse_list_parts(xml: &str) -> Result<ListPartsResult> {
    let root = parse_document(xml)?;
    let mut out = ListPartsResult {
        is_truncated: bool_text(&root, "IsTruncated"),
        next_part_number_marker: root.child_text("NextPartNumberMarker").and_then(|v| v.parse().ok()),
        ..ListPartsResult::default()
    };
    for p in root.children_named("Part") {
        out.parts.push(PartInfo {
            part_number: u64_text(p, "PartNumber") as u32,
            etag: p.child_text("ETag").unwrap_or_default().trim_matches('"').into(),
            size: u64_text(p, "Size"),
            last_modified: p.child_text("LastModified"),
        });
    }
    Ok(out)
}

pub fn parse_list_multipart_uploads(xml: &str) -> Result<Vec<MultipartUploadInfo>> {
    let root = parse_document(xml)?;
    let mut out = Vec::new();
    for u in root.children_named("Upload") {
        out.push(MultipartUploadInfo {
            key: u.child_text("Key").unwrap_or_default(),
            upload_id: u.child_text("UploadId").unwrap_or_default(),
            initiated: u.child_text("Initiated"),
        });
    }
    Ok(out)
}

pub fn parse_versioning(xml: &str) -> Result<String> {
    Ok(parse_document(xml)?.child_text("Status").unwrap_or_default())
}

pub fn parse_location(xml: &str) -> Result<String> {
    Ok(parse_document(xml)?.own_text())
}

pub fn parse_tagging(xml: &str) -> Result<Vec<(String, String)>> {
    let root = parse_document(xml)?;
    let mut out = Vec::new();
    if let Some(set) = root.child("TagSet") {
        for tag in set.children_named("Tag") {
            out.push((tag.child_text("Key").unwrap_or_default(), tag.child_text("Value").unwrap_or_default()));
        }
    }
    Ok(out)
}

pub fn parse_website(xml: &str) -> Result<WebsiteConfig> {
    let root = parse_document(xml)?;
    Ok(WebsiteConfig {
        index: root.child("IndexDocument").and_then(|n| n.child_text("Suffix")).or_else(|| root.child_text("IndexDocument")),
        error: root.child("ErrorDocument").and_then(|n| n.child_text("Key")).or_else(|| root.child_text("ErrorDocument")),
    })
}

pub fn parse_logging(xml: &str) -> Result<LoggingConfig> {
    let root = parse_document(xml)?;
    let enabled = root.child("LoggingEnabled");
    Ok(LoggingConfig {
        target_bucket: enabled.and_then(|n| n.child_text("TargetBucket")),
        target_prefix: enabled.and_then(|n| n.child_text("TargetPrefix")),
    })
}

pub fn parse_retention(xml: &str) -> Result<RetentionConfig> {
    let root = parse_document(xml)?;
    Ok(RetentionConfig {
        mode: root.child_text("Mode").unwrap_or_default(),
        retain_until_date: root.child_text("RetainUntilDate").unwrap_or_default(),
    })
}

pub fn parse_legal_hold(xml: &str) -> Result<String> {
    Ok(parse_document(xml)?.child_text("Status").unwrap_or_default())
}

pub fn parse_public_access_block(xml: &str) -> Result<PublicAccessBlockConfig> {
    let root = parse_document(xml)?;
    Ok(PublicAccessBlockConfig {
        block_public_acls: bool_text(&root, "BlockPublicAcls"),
        ignore_public_acls: bool_text(&root, "IgnorePublicAcls"),
        block_public_policy: bool_text(&root, "BlockPublicPolicy"),
        restrict_public_buckets: bool_text(&root, "RestrictPublicBuckets"),
    })
}

pub fn parse_ownership(xml: &str) -> Result<String> {
    let root = parse_document(xml)?;
    Ok(root.child("Rules").and_then(|r| r.child("ObjectOwnership")).map(|n| n.own_text()).unwrap_or_else(|| root.child_text("ObjectOwnership").unwrap_or_default()))
}

pub fn first_tag_text(xml: &str, tag: &str) -> Result<Option<String>> {
    let root = parse_document(xml)?;
    Ok(find_descendant(&root, tag).map(|n| n.own_text()).filter(|s| !s.is_empty()))
}

pub fn complete_multipart_xml(parts: &[(u32, String)]) -> String {
    let mut s = String::from("<CompleteMultipartUpload>");
    for (n, etag) in parts {
        s.push_str(&format!("<Part><PartNumber>{n}</PartNumber><ETag>\"{}\"</ETag></Part>", xml_escape(etag)));
    }
    s.push_str("</CompleteMultipartUpload>");
    s
}

pub fn delete_targets_xml(targets: &[(String, Option<String>)]) -> String {
    let mut s = String::from("<Delete><Quiet>false</Quiet>");
    for (key, version_id) in targets {
        s.push_str("<Object><Key>");
        s.push_str(&xml_escape(key));
        s.push_str("</Key>");
        if let Some(version) = version_id {
            s.push_str("<VersionId>");
            s.push_str(&xml_escape(version));
            s.push_str("</VersionId>");
        }
        s.push_str("</Object>");
    }
    s.push_str("</Delete>");
    s
}

pub fn delete_objects_xml(keys: &[String]) -> String {
    let targets: Vec<_> = keys.iter().map(|k| (k.clone(), None)).collect();
    delete_targets_xml(&targets)
}

pub fn tagging_xml(tags: &[(String, String)]) -> String {
    let mut s = String::from("<Tagging><TagSet>");
    for (key, value) in tags {
        s.push_str(&format!("<Tag><Key>{}</Key><Value>{}</Value></Tag>", xml_escape(key), xml_escape(value)));
    }
    s.push_str("</TagSet></Tagging>");
    s
}

pub fn versioning_xml(enabled: bool) -> String {
    format!("<VersioningConfiguration><Status>{}</Status></VersioningConfiguration>", if enabled { "Enabled" } else { "Suspended" })
}

pub fn ownership_xml(rule: &str) -> String {
    format!("<OwnershipControls><Rules><ObjectOwnership>{}</ObjectOwnership></Rules></OwnershipControls>", xml_escape(rule))
}

pub fn public_access_block_xml(config: &PublicAccessBlockConfig) -> String {
    format!(
        "<PublicAccessBlockConfiguration><BlockPublicAcls>{}</BlockPublicAcls><IgnorePublicAcls>{}</IgnorePublicAcls><BlockPublicPolicy>{}</BlockPublicPolicy><RestrictPublicBuckets>{}</RestrictPublicBuckets></PublicAccessBlockConfiguration>",
        config.block_public_acls, config.ignore_public_acls, config.block_public_policy, config.restrict_public_buckets
    )
}

pub fn legal_hold_xml(enabled: bool) -> String {
    format!("<LegalHold><Status>{}</Status></LegalHold>", if enabled { "ON" } else { "OFF" })
}

pub fn retention_xml(mode: &str, retain_until_date: &str) -> String {
    format!("<Retention><Mode>{}</Mode><RetainUntilDate>{}</RetainUntilDate></Retention>", xml_escape(mode), xml_escape(retain_until_date))
}

pub fn request_payment_xml(requester_pays: bool) -> String {
    format!("<RequestPaymentConfiguration><Payer>{}</Payer></RequestPaymentConfiguration>", if requester_pays { "Requester" } else { "BucketOwner" })
}

pub fn logging_xml(target_bucket: Option<&str>, target_prefix: Option<&str>) -> String {
    if let (Some(bucket), Some(prefix)) = (target_bucket, target_prefix) {
        format!("<BucketLoggingStatus><LoggingEnabled><TargetBucket>{}</TargetBucket><TargetPrefix>{}</TargetPrefix></LoggingEnabled></BucketLoggingStatus>", xml_escape(bucket), xml_escape(prefix))
    } else {
        "<BucketLoggingStatus></BucketLoggingStatus>".into()
    }
}

pub fn website_xml(index: Option<&str>, error: Option<&str>) -> String {
    let mut s = String::from("<WebsiteConfiguration>");
    if let Some(index) = index {
        s.push_str(&format!("<IndexDocument><Suffix>{}</Suffix></IndexDocument>", xml_escape(index)));
    }
    if let Some(error) = error {
        s.push_str(&format!("<ErrorDocument><Key>{}</Key></ErrorDocument>", xml_escape(error)));
    }
    s.push_str("</WebsiteConfiguration>");
    s
}

pub fn lifecycle_xml(expiry_date: Option<&str>, expiry_days: Option<u32>, prefix: Option<&str>) -> String {
    let mut expiration = String::new();
    if let Some(date) = expiry_date {
        expiration.push_str(&format!("<Date>{}</Date>", xml_escape(date)));
    }
    if let Some(days) = expiry_days {
        expiration.push_str(&format!("<Days>{days}</Days>"));
    }
    format!(
        "<LifecycleConfiguration><Rule><ID>s3jet-expiration</ID><Status>Enabled</Status><Filter><Prefix>{}</Prefix></Filter><Expiration>{expiration}</Expiration></Rule></LifecycleConfiguration>",
        xml_escape(prefix.unwrap_or_default())
    )
}

pub fn restore_request_xml(days: u32, priority: &str) -> String {
    let tier = match priority.to_ascii_lowercase().as_str() {
        "bulk" => "Bulk",
        "expedited" => "Expedited",
        _ => "Standard",
    };
    format!("<RestoreRequest><Days>{days}</Days><GlacierJobParameters><Tier>{tier}</Tier></GlacierJobParameters></RestoreRequest>")
}

pub fn acl_xml(grants: &[(String, String)]) -> String {
    let mut s = String::from("<AccessControlPolicy><AccessControlList>");
    for (permission, grantee) in grants {
        s.push_str(&format!("<Grant><Grantee><ID>{}</ID></Grantee><Permission>{}</Permission></Grant>", xml_escape(grantee), xml_escape(permission)));
    }
    s.push_str("</AccessControlList></AccessControlPolicy>");
    s
}

pub fn notification_xml(destination: Option<&str>, event: Option<&str>) -> String {
    if let Some(destination) = destination {
        format!("<NotificationConfiguration><TopicConfiguration><Topic>{}</Topic><Event>{}</Event></TopicConfiguration></NotificationConfiguration>", xml_escape(destination), xml_escape(event.unwrap_or("s3:ObjectCreated:*")))
    } else {
        "<NotificationConfiguration></NotificationConfiguration>".into()
    }
}

pub fn parse_cloudfront_distributions(xml_text: &str) -> Result<Vec<CloudFrontDistributionSummary>> {
    let root = parse_document(xml_text)?;
    let mut out = Vec::new();
    for item in root.children.iter().flat_map(|n| n.children_named("DistributionSummary")) {
        out.push(CloudFrontDistributionSummary {
            id: item.child_text("Id").unwrap_or_default(),
            arn: item.child_text("ARN"),
            status: item.child_text("Status"),
            enabled: bool_text(item, "Enabled"),
            domain_name: item.child_text("DomainName"),
            comment: item.child_text("Comment"),
        });
    }
    if out.is_empty() {
        for item in root.children_named("DistributionSummary") {
            out.push(CloudFrontDistributionSummary {
                id: item.child_text("Id").unwrap_or_default(),
                arn: item.child_text("ARN"),
                status: item.child_text("Status"),
                enabled: bool_text(item, "Enabled"),
                domain_name: item.child_text("DomainName"),
                comment: item.child_text("Comment"),
            });
        }
    }
    Ok(out)
}

pub fn parse_cloudfront_distribution(xml_text: &str) -> Result<CloudFrontDistribution> {
    let root = parse_document(xml_text)?;
    let cfg = root.child("DistributionConfig");
    let mut aliases = Vec::new();
    let mut origins = Vec::new();
    if let Some(cfg) = cfg {
        if let Some(items) = cfg.child("Aliases").and_then(|a| a.child("Items")) {
            aliases.extend(items.children_named("CNAME").map(|n| n.own_text()));
        }
        if let Some(items) = cfg.child("Origins").and_then(|a| a.child("Items")) {
            origins.extend(items.children_named("Origin").filter_map(|o| o.child_text("DomainName")));
        }
    }
    Ok(CloudFrontDistribution {
        id: root.child_text("Id").unwrap_or_default(),
        status: root.child_text("Status"),
        enabled: cfg.is_some_and(|c| bool_text(c, "Enabled")),
        domain_name: root.child_text("DomainName"),
        comment: cfg.and_then(|c| c.child_text("Comment")),
        default_root_object: cfg.and_then(|c| c.child_text("DefaultRootObject")),
        aliases,
        origins,
        etag: None,
    })
}

pub fn parse_cloudfront_invalidation(xml_text: &str) -> Result<CloudFrontInvalidation> {
    let root = parse_document(xml_text)?;
    let mut paths = Vec::new();
    if let Some(items) = root.child("InvalidationBatch").and_then(|b| b.child("Paths")).and_then(|p| p.child("Items")) {
        paths.extend(items.children_named("Path").map(|n| n.own_text()));
    }
    Ok(CloudFrontInvalidation {
        id: root.child_text("Id").unwrap_or_default(),
        status: root.child_text("Status"),
        paths,
    })
}

pub fn cloudfront_distribution_config_xml(enabled: bool, comment: Option<&str>, default_root_object: Option<&str>, aliases: &[String], origin_domain: &str) -> String {
    let mut s = String::from("<DistributionConfig><CallerReference>s3jet</CallerReference><Aliases><Quantity>");
    s.push_str(&aliases.len().to_string());
    s.push_str("</Quantity>");
    if !aliases.is_empty() {
        s.push_str("<Items>");
        for alias in aliases {
            s.push_str(&format!("<CNAME>{}</CNAME>", xml_escape(alias)));
        }
        s.push_str("</Items>");
    }
    s.push_str(&format!(
        "</Aliases><DefaultRootObject>{}</DefaultRootObject><Origins><Quantity>1</Quantity><Items><Origin><Id>origin</Id><DomainName>{}</DomainName><S3OriginConfig><OriginAccessIdentity></OriginAccessIdentity></S3OriginConfig></Origin></Items></Origins><DefaultCacheBehavior><TargetOriginId>origin</TargetOriginId><ViewerProtocolPolicy>allow-all</ViewerProtocolPolicy><TrustedSigners><Enabled>false</Enabled><Quantity>0</Quantity></TrustedSigners><ForwardedValues><QueryString>false</QueryString><Cookies><Forward>none</Forward></Cookies></ForwardedValues><MinTTL>0</MinTTL></DefaultCacheBehavior><Comment>{}</Comment><Enabled>{}</Enabled></DistributionConfig>",
        xml_escape(default_root_object.unwrap_or_default()),
        xml_escape(origin_domain),
        xml_escape(comment.unwrap_or_default()),
        enabled
    ));
    s
}

pub fn cloudfront_invalidation_xml(paths: &[String], caller_reference: &str) -> String {
    let mut s = format!("<InvalidationBatch><Paths><Quantity>{}</Quantity>", paths.len());
    if !paths.is_empty() {
        s.push_str("<Items>");
        for path in paths {
            s.push_str(&format!("<Path>{}</Path>", xml_escape(path)));
        }
        s.push_str("</Items>");
    }
    s.push_str(&format!("</Paths><CallerReference>{}</CallerReference></InvalidationBatch>", xml_escape(caller_reference)));
    s
}

pub fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            '\r' => out.push_str("&#13;"),
            '\n' => out.push_str("&#10;"),
            _ => out.push(ch),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_v2_listing() {
        let x = "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><IsTruncated>false</IsTruncated><Contents><Key>a</Key><Size>3</Size><ETag>\"abc\"</ETag></Contents><CommonPrefixes><Prefix>p/</Prefix></CommonPrefixes></ListBucketResult>";
        let r = parse_list_objects(x).unwrap();
        assert_eq!(r.objects[0].key, "a");
        assert_eq!(r.objects[0].size, 3);
        assert_eq!(r.common_prefixes, vec!["p/"]);
    }

    #[test]
    fn detects_embedded_error_in_200_copy() {
        let x = "<Error><Code>InternalError</Code><Message>copy failed</Message></Error>";
        assert!(parse_copy_object(x).is_err());
    }

    #[test]
    fn delete_partial_errors() {
        let x = "<DeleteResult><Deleted><Key>a</Key></Deleted><Error><Key>b</Key><Code>AccessDenied</Code><Message>no</Message></Error></DeleteResult>";
        let r = parse_delete_objects(x).unwrap();
        assert_eq!(r.deleted.len(), 1);
        assert_eq!(r.errors.len(), 1);
    }

    #[test]
    fn entities_numeric_cdata_attributes_and_versions() {
        let x = "<ListVersionsResult xmlns=\"x\"><IsTruncated>true</IsTruncated><NextKeyMarker>a&amp;b</NextKeyMarker><NextVersionIdMarker>v&#50;</NextVersionIdMarker><Version><Key><![CDATA[x<y]]></Key><VersionId>v1</VersionId><Size>1</Size></Version></ListVersionsResult>";
        let r = parse_list_object_versions(x).unwrap();
        assert_eq!(r.next_marker.as_deref(), Some("a&b"));
        assert_eq!(r.next_version_id_marker.as_deref(), Some("v2"));
        assert_eq!(r.objects[0].key, "x<y");
    }

    #[test]
    fn parses_self_closing_location() {
        assert_eq!(parse_location("<LocationConstraint xmlns=\"x\"/>").unwrap(), "");
    }

    #[test]
    fn object_keys_preserve_space_and_control_characters() {
        let key = "  leading/trailing \r\n&.bin  ";
        let x = format!("<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>{}</Key><Size> 1 </Size></Contents><NextContinuationToken> token&#13; </NextContinuationToken></ListBucketResult>", xml_escape(key));
        let r = parse_list_objects(&x).unwrap();
        assert_eq!(r.objects[0].key, key);
        assert_eq!(r.objects[0].size, 1);
        assert_eq!(r.next_continuation_token.as_deref(), Some(" token\r "));
    }

    #[test]
    fn rejects_non_s3_listing_roots() {
        assert!(parse_list_objects("<html><body>not s3</body></html>").is_err());
        assert!(parse_list_objects("").is_err());
        assert!(parse_list_object_versions("<ListBucketResult></ListBucketResult>").is_err());
    }
}
