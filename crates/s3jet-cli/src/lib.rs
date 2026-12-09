pub mod compat;
pub mod lexer;

use crate::compat::{Personality, detect_personality};
use crate::lexer::normalize_args;
use bytes::Bytes;
use clap::{Args, Parser, Subcommand};
use futures::stream::{FuturesUnordered, StreamExt};
use s3jet_core::{
    Credentials, FilterAction, FilterEngine, FilterMode, ProviderCapabilities, Result, S3Config,
    S3JetError, S3Uri, StorageUrl,
};
use s3jet_engine::{
    BufferPool, SyncMode, SyncOptions, TransferEngine, TransferOptions,
    default_memory_budget, delete_objects_pipelined, endpoint_from_storage, parse_batch,
    parse_memory_limit, read_batch_source, safe_destination, sync, walk_local, walk_local_dirs,
};
use s3jet_s3::{S3Client, S3ClientConfig, TransportConfig};
use serde_json::json;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

mod extended;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug, Clone, Args, Default)]
pub struct GlobalOpts {
    #[arg(long, global = true)]
    pub compat: Option<String>,
    #[arg(long, global = true)]
    pub endpoint_url: Option<String>,
    #[arg(long, global = true, default_value_t = 256)]
    pub numworkers: usize,
    #[arg(long, global = true, default_value_t = 10)]
    pub retry_count: u32,
    #[arg(long, global = true)]
    pub no_verify_ssl: bool,
    #[arg(long, global = true)]
    pub no_check_certificate: bool,
    #[arg(long, global = true)]
    pub no_check_hostname: bool,
    #[arg(long, global = true)]
    pub no_connection_pooling: bool,
    #[arg(long, global = true)]
    pub no_sign_request: bool,
    #[arg(long, global = true)]
    pub use_list_objects_v1: bool,
    #[arg(long, global = true, num_args = 0..=1, default_missing_value = "true")]
    pub request_payer: Option<String>,
    #[arg(long, global = true)]
    pub profile: Option<String>,
    #[arg(long, global = true)]
    pub credentials_file: Option<PathBuf>,
    #[arg(long, global = true)]
    pub config: Option<PathBuf>,
    #[arg(long, global = true)]
    pub ca_certs: Option<PathBuf>,
    #[arg(long, global = true)]
    pub ssl_cert: Option<PathBuf>,
    #[arg(long, global = true)]
    pub ssl_key: Option<PathBuf>,
    #[arg(long, global = true)]
    pub signature_v2: bool,
    #[arg(long, global = true)]
    pub sign_payload: bool,
    #[arg(long, global = true)]
    pub json: bool,
    #[arg(long, global = true)]
    pub stat: bool,
    #[arg(long = "dry-run", short = 'n', global = true)]
    pub dry_run: bool,
    #[arg(long, global = true)]
    pub log: Option<String>,
    #[arg(long, global = true)]
    pub checksum: Option<String>,
    #[arg(long, global = true)]
    pub memory_limit: Option<String>,
    #[arg(long, global = true)]
    pub concurrency: Option<usize>,
    #[arg(long = "part-size", short = 'p', global = true)]
    pub part_size: Option<u64>,
    #[arg(long, global = true)]
    pub exclude: Vec<String>,
    #[arg(long, global = true)]
    pub include: Vec<String>,
    #[arg(long, global = true)]
    pub rexclude: Vec<String>,
    #[arg(long, global = true)]
    pub rinclude: Vec<String>,
    #[arg(long, global = true)]
    pub exclude_from: Vec<PathBuf>,
    #[arg(long, global = true)]
    pub include_from: Vec<PathBuf>,
    #[arg(long, global = true)]
    pub rexclude_from: Vec<PathBuf>,
    #[arg(long, global = true)]
    pub rinclude_from: Vec<PathBuf>,
    #[arg(long, global = true)]
    pub delete: bool,
    #[arg(long, global = true)]
    pub size_only: bool,
    #[arg(long, global = true)]
    pub check_md5: bool,
    #[arg(long, global = true)]
    pub skip_existing: bool,
    #[arg(long, short = 'r', global = true)]
    pub recursive: bool,
    #[arg(long, short = 'f', global = true)]
    pub force: bool,
    #[arg(long, global = true)]
    pub max_delete: Option<usize>,
    #[arg(long, global = true)]
    pub raw: bool,
    #[arg(long, global = true)]
    pub full_path: bool,
    #[arg(long, global = true)]
    pub query: Option<String>,
    #[arg(long, global = true, default_value = "json")]
    pub input_serialization: String,
    #[arg(long, global = true, default_value = "json")]
    pub output_serialization: String,
    #[arg(long, global = true)]
    pub method: Option<String>,
    #[arg(long, global = true, default_value_t = 3600)]
    pub expires_in: u64,
    #[arg(long, global = true)]
    pub no_follow_symlinks: bool,
    #[arg(long, global = true)]
    pub install_completion: Option<String>,
    #[arg(long, global = true)]
    pub sse: Option<String>,
    #[arg(long, global = true)]
    pub server_side_encryption: bool,
    #[arg(long, global = true)]
    pub sse_kms_key_id: Option<String>,
    #[arg(long, global = true)]
    pub acl: Option<String>,
    #[arg(long, global = true)]
    pub use_header: Option<String>,
    #[arg(long, global = true)]
    pub storage_class: Option<String>,
    #[arg(long, global = true)]
    pub cache_control: Option<String>,
    #[arg(long, global = true)]
    pub expires: Option<String>,
    #[arg(long, global = true)]
    pub content_type: Option<String>,
    #[arg(long, global = true)]
    pub content_encoding: Option<String>,
    #[arg(long, global = true)]
    pub content_disposition: Option<String>,
    #[arg(long, global = true)]
    pub show_progress: bool,
    #[arg(long, global = true)]
    pub sp: bool,
    #[arg(long, global = true)]
    pub fsync: bool,
    #[arg(long, global = true)]
    pub flatten: bool,
    #[arg(long, global = true)]
    pub no_clobber: bool,
    #[arg(long, global = true)]
    pub if_size_differ: bool,
    #[arg(long, global = true)]
    pub if_source_newer: bool,
    #[arg(long, global = true)]
    pub version_id: Option<String>,
    #[arg(long, global = true)]
    pub all_versions: bool,
    #[arg(long, global = true)]
    pub etag: bool,
    #[arg(long, global = true, alias = "human-readable-sizes")]
    pub humanize: bool,
    #[arg(long, global = true)]
    pub group: bool,
    #[arg(long, global = true)]
    pub show_fullpath: bool,
    #[arg(long, global = true, alias = "metadata-directive")]
    pub meta_directive: Option<String>,
    #[arg(long, global = true)]
    pub metadata: Vec<String>,
    #[arg(long, global = true)]
    pub force_glacier_transfer: bool,
    #[arg(long, global = true)]
    pub ignore_glacier_warnings: bool,
    #[arg(long, global = true)]
    pub source_region: Option<String>,
    #[arg(long, global = true)]
    pub destination_region: Option<String>,
    #[arg(long, global = true)]
    pub no_such_upload_retry_count: Option<u32>,
    #[arg(long, global = true)]
    pub delimiter: Option<String>,
    #[arg(long, global = true)]
    pub compression: Option<String>,
    #[arg(long, global = true)]
    pub structure: Option<String>,
    #[arg(long, global = true)]
    pub output_format: Option<String>,
    #[arg(long = "expire", global = true)]
    pub expire_duration: Option<String>,
    #[arg(long = "continue", global = true)]
    pub continue_download: bool,
    #[arg(long, global = true)]
    pub continue_put: bool,
    #[arg(long, global = true)]
    pub upload_id: Option<String>,
    #[arg(long, global = true)]
    pub add_destination: Vec<String>,
    #[arg(long, global = true)]
    pub limit_rate: Option<String>,
    #[arg(long, global = true)]
    pub encrypt: bool,
    #[arg(long, global = true)]
    pub gpg_command: Option<String>,
    #[arg(long, global = true)]
    pub gpg_passphrase: Option<String>,
    #[arg(long, global = true)]
    pub guess_mime_type: bool,
    #[arg(long, global = true)]
    pub mime_type: Option<String>,
    #[arg(long, global = true)]
    pub default_mime_type: Option<String>,
    #[arg(long, global = true)]
    pub no_mime_magic: bool,
    #[arg(long, global = true)]
    pub add_header: Vec<String>,
    #[arg(long, global = true)]
    pub add_encoding_exts: Vec<String>,
    #[arg(long, global = true)]
    pub disable_multipart: bool,
    #[arg(long, alias = "rr", global = true)]
    pub reduced_redundancy: bool,
    #[arg(long, global = true)]
    pub acl_public: bool,
    #[arg(long, global = true)]
    pub acl_private: bool,
    #[arg(long, global = true)]
    pub cf_invalidate: bool,
    #[arg(long, global = true)]
    pub delete_after_fetch: bool,
    #[arg(long, global = true)]
    pub preserve: bool,
    #[arg(long, global = true)]
    pub no_preserve: bool,
    #[arg(long, global = true)]
    pub remove_header: Vec<String>,
    #[arg(long = "restore-days", short = 'D', global = true)]
    pub restore_days: Option<u32>,
    #[arg(long, global = true)]
    pub restore_priority: Option<String>,
    #[arg(long, global = true)]
    pub acl_grant: Vec<String>,
    #[arg(long, global = true)]
    pub acl_revoke: Vec<String>,
    #[arg(long, global = true)]
    pub bypass_governance: bool,
    #[arg(long, global = true)]
    pub requester_pays: bool,
    #[arg(long, global = true)]
    pub access_logging_target_prefix: Option<String>,
    #[arg(long, global = true)]
    pub access_logging_target_bucket: Option<String>,
    #[arg(long, global = true)]
    pub no_access_logging: bool,
    #[arg(long, global = true)]
    pub expiry_date: Option<String>,
    #[arg(long, global = true)]
    pub expiry_days: Option<u32>,
    #[arg(long, global = true)]
    pub expiry_prefix: Option<String>,
    #[arg(long, global = true)]
    pub skip_destination_validation: bool,
    #[arg(long, global = true)]
    pub ws_index: Option<String>,
    #[arg(long, global = true)]
    pub ws_error: Option<String>,
    #[arg(long, global = true)]
    pub enable: bool,
    #[arg(long, global = true)]
    pub disable: bool,
    #[arg(long, global = true)]
    pub cf_invalidate_default_index: bool,
    #[arg(long, global = true)]
    pub cf_no_invalidate_default_index_root: bool,
    #[arg(long, global = true)]
    pub cf_add_cname: Vec<String>,
    #[arg(long, global = true)]
    pub cf_remove_cname: Vec<String>,
    #[arg(long, global = true)]
    pub cf_comment: Option<String>,
    #[arg(long, global = true)]
    pub cf_default_root_object: Option<String>,
    #[arg(long, global = true)]
    pub cf_endpoint_url: Option<String>,
    #[arg(long, global = true)]
    pub configure: bool,
    #[arg(long, global = true)]
    pub dump_config: bool,
    #[arg(long, global = true)]
    pub cache_file: Option<PathBuf>,
    #[arg(long, global = true)]
    pub delete_after: bool,
    #[arg(long, global = true)]
    pub keep_dirs: bool,
    #[arg(long, global = true)]
    pub files_from: Vec<String>,
    #[arg(long, global = true)]
    pub exit_on_error: bool,
    #[arg(long, global = true)]
    pub stop_on_error: bool,
    #[arg(long, global = true)]
    pub set: Option<String>,
    #[arg(long, global = true)]
    pub long_listing: bool,
    #[arg(long, global = true)]
    pub follow_symlinks: bool,
    #[arg(long, global = true)]
    pub ssl: bool,
    #[arg(long, global = true)]
    pub quiet: bool,
    #[arg(long, global = true)]
    pub verbose: bool,
    #[arg(long, global = true)]
    pub debug: bool,
}

#[derive(Debug, Clone, Args)]
pub struct PositionalArgs {
    #[arg(num_args = 0..)]
    pub args: Vec<String>,
}

#[derive(Debug, Clone, Subcommand)]
pub enum Commands {
    Ls(PositionalArgs),
    Cp(PositionalArgs),
    Mv(PositionalArgs),
    #[command(alias = "del")]
    Rm(PositionalArgs),
    Mb(PositionalArgs),
    Rb(PositionalArgs),
    Sync(PositionalArgs),
    Du(PositionalArgs),
    Cat(PositionalArgs),
    Pipe(PositionalArgs),
    Run(PositionalArgs),
    Select(PositionalArgs),
    Head(PositionalArgs),
    Presign(PositionalArgs),
    #[command(name = "bucket-version")]
    BucketVersion(PositionalArgs),
    #[command(name = "la")]
    La(PositionalArgs),
    #[command(name = "put")]
    Put(PositionalArgs),
    #[command(name = "get")]
    Get(PositionalArgs),
    #[command(name = "info")]
    Info(PositionalArgs),
    #[command(name = "modify")]
    Modify(PositionalArgs),
    #[command(name = "restore")]
    Restore(PositionalArgs),
    #[command(name = "fixbucket")]
    Fixbucket(PositionalArgs),
    #[command(name = "setacl")]
    Setacl(PositionalArgs),
    #[command(name = "setversioning")]
    Setversioning(PositionalArgs),
    #[command(name = "setownership")]
    Setownership(PositionalArgs),
    #[command(name = "setblockpublicaccess")]
    Setblockpublicaccess(PositionalArgs),
    #[command(name = "setobjectlegalhold")]
    Setobjectlegalhold(PositionalArgs),
    #[command(name = "setobjectretention")]
    Setobjectretention(PositionalArgs),
    #[command(name = "setpolicy")]
    Setpolicy(PositionalArgs),
    #[command(name = "getpolicy")]
    Getpolicy(PositionalArgs),
    #[command(name = "delpolicy")]
    Delpolicy(PositionalArgs),
    #[command(name = "setcors")]
    Setcors(PositionalArgs),
    #[command(name = "getcors")]
    Getcors(PositionalArgs),
    #[command(name = "delcors")]
    Delcors(PositionalArgs),
    #[command(name = "payer")]
    Payer(PositionalArgs),
    #[command(name = "accesslog")]
    Accesslog(PositionalArgs),
    #[command(name = "settagging")]
    Settagging(PositionalArgs),
    #[command(name = "gettagging")]
    Gettagging(PositionalArgs),
    #[command(name = "deltagging")]
    Deltagging(PositionalArgs),
    #[command(name = "expire")]
    Expire(PositionalArgs),
    #[command(name = "setlifecycle")]
    Setlifecycle(PositionalArgs),
    #[command(name = "getlifecycle")]
    Getlifecycle(PositionalArgs),
    #[command(name = "dellifecycle")]
    Dellifecycle(PositionalArgs),
    #[command(name = "setnotification")]
    Setnotification(PositionalArgs),
    #[command(name = "getnotification")]
    Getnotification(PositionalArgs),
    #[command(name = "delnotification")]
    Delnotification(PositionalArgs),
    #[command(name = "multipart")]
    Multipart(PositionalArgs),
    #[command(name = "listmp")]
    Listmp(PositionalArgs),
    #[command(name = "abortmp")]
    Abortmp(PositionalArgs),
    #[command(name = "sign")]
    Sign(PositionalArgs),
    #[command(name = "signurl")]
    Signurl(PositionalArgs),
    #[command(name = "ws-create")]
    WsCreate(PositionalArgs),
    #[command(name = "ws-delete")]
    WsDelete(PositionalArgs),
    #[command(name = "ws-info")]
    WsInfo(PositionalArgs),
    #[command(name = "cflist")]
    Cflist(PositionalArgs),
    #[command(name = "cfinfo")]
    Cfinfo(PositionalArgs),
    #[command(name = "cfcreate")]
    Cfcreate(PositionalArgs),
    #[command(name = "cfdelete")]
    Cfdelete(PositionalArgs),
    #[command(name = "cfmodify")]
    Cfmodify(PositionalArgs),
    #[command(name = "cfinval")]
    Cfinval(PositionalArgs),
    #[command(name = "cfinvalinfo")]
    Cfinvalinfo(PositionalArgs),
    Version(PositionalArgs),
}

#[derive(Debug, Parser)]
#[command(name = "s3jet", version = VERSION, about = "fast S3 command-line client", disable_help_subcommand = true)]
pub struct Cli {
    #[command(flatten)]
    pub global: GlobalOpts,
    #[command(subcommand)]
    pub command: Option<Commands>,
}

pub fn print_fast_help() {
    println!("s3jet {VERSION}\n\nUsage: s3jet [OPTIONS] <COMMAND>\n\nCommands:\n  ls la cp mv rm del mb rb sync du cat pipe run select head presign bucket-version version\n  put get info modify restore fixbucket setacl setversioning setownership setblockpublicaccess\n  setobjectlegalhold setobjectretention setpolicy getpolicy delpolicy setcors getcors delcors\n  payer accesslog settagging gettagging deltagging expire setlifecycle getlifecycle dellifecycle\n  setnotification getnotification delnotification multipart listmp abortmp sign signurl\n  ws-create ws-delete ws-info cflist cfinfo cfcreate cfdelete cfmodify cfinval cfinvalinfo\n\nOptions:\n  --endpoint-url <URL>       S3 endpoint\n  --numworkers <N>           global worker count\n  --json                     machine-readable output\n  --dry-run                  print planned work only\n  --compat <PERSONALITY>     native, s5cmd, or s3cmd\n  --configure                interactive s3cmd-style configuration\n  --dump-config              print effective configuration with secrets redacted\n  -h, --help                 print help\n  -V, --version              print version");
}

pub fn fast_path(argv: &[String]) -> Option<i32> {
    if argv.iter().skip(1).any(|a| a == "--help" || a == "-h") {
        print_fast_help();
        return Some(0);
    }
    if argv.iter().skip(1).any(|a| a == "--version" || a == "-V") {
        println!("s3jet version {VERSION}");
        return Some(0);
    }
    let non_program: Vec<_> = argv.iter().skip(1).filter(|a| !a.starts_with("--compat")).collect();
    if non_program.len() == 1 {
        match non_program[0].as_str() {
            "version" | "--version" | "-V" => {
                println!("s3jet version {VERSION}");
                return Some(0);
            }
            "--help" | "-h" | "help" => {
                print_fast_help();
                return Some(0);
            }
            _ => {}
        }
    }
    None
}

pub async fn main_async(argv: Vec<String>) -> i32 {
    match Box::pin(run(argv)).await {
        Ok(code) => code,
        Err(e) => {
            eprintln!("ERROR: {e}");
            e.exit_code()
        }
    }
}

async fn run(argv: Vec<String>) -> Result<i32> {
    let (personality, argv) = detect_personality(&argv);
    let argv = normalize_args(personality, argv);
    let cli = match Cli::try_parse_from(&argv) {
        Ok(c) => c,
        Err(e) => {
            if e.kind() == clap::error::ErrorKind::DisplayHelp || e.kind() == clap::error::ErrorKind::DisplayVersion {
                print!("{e}");
                return Ok(0);
            }
            eprint!("{e}");
            return Ok(2);
        }
    };
    if let Some(shell) = &cli.global.install_completion {
        print_completion(shell);
        return Ok(0);
    }
    let Some(command) = cli.command.clone() else {
        if cli.global.dump_config {
            let cfg = S3Config::load(cli.global.profile.as_deref(), cli.global.credentials_file.as_deref(), cli.global.config.as_deref(), cli.global.no_sign_request)?;
            println!("[default]");
            if let Some(creds) = &cfg.credentials {
                println!("access_key = {}", creds.access_key_id);
                println!("secret_key = <redacted>");
                if creds.session_token.is_some() { println!("session_token = <redacted>"); }
            }
            if let Some(v) = &cfg.region { println!("bucket_location = {v}"); }
            if let Some(v) = &cfg.endpoint_url { println!("endpoint_url = {v}"); }
            if let Some(v) = &cfg.host_base { println!("host_base = {v}"); }
            if let Some(v) = &cfg.host_bucket { println!("host_bucket = {v}"); }
            println!("use_https = {}", cfg.use_https);
            println!("check_ssl_certificate = {}", cfg.check_ssl_certificate);
            println!("check_ssl_hostname = {}", cfg.check_ssl_hostname);
            println!("signature_v2 = {}", cfg.signature_v2);
            if let Some(v) = cfg.multipart_chunk_size_mb { println!("multipart_chunk_size_mb = {v}"); }
            if let Some(v) = cfg.limitrate { println!("limitrate = {v}"); }
            println!("preserve = {}", cfg.preserve_attrs);
            if let Some(v) = &cfg.gpg_command { println!("gpg_command = {v}"); }
            return Ok(0);
        }
        if cli.global.configure {
            configure_wizard(&cli.global)?;
            return Ok(0);
        }
        print_fast_help();
        return Ok(0);
    };
    Box::pin(execute_command(Arc::new(cli.global), command, personality)).await
}

fn configure_wizard(global: &GlobalOpts) -> Result<()> {
    fn prompt(label: &str) -> Result<String> {
        print!("{label}: ");
        std::io::stdout().flush()?;
        let mut line = String::new();
        std::io::stdin().read_line(&mut line)?;
        Ok(line.trim().to_string())
    }
    let access = prompt("Access Key")?;
    let secret = prompt("Secret Key")?;
    let region = prompt("Default Region [us-east-1]")?;
    let endpoint = prompt("S3 Endpoint []")?;
    let path = global.config.clone().unwrap_or_else(|| dirs::home_dir().unwrap_or_else(|| PathBuf::from(".")).join(".s3cfg"));
    if let Some(parent) = path.parent() { std::fs::create_dir_all(parent)?; }
    let mut text = format!("[default]\naccess_key = {access}\nsecret_key = {secret}\nbucket_location = {}\n", if region.is_empty() { "us-east-1" } else { &region });
    if !endpoint.is_empty() { text.push_str(&format!("host_base = {endpoint}\nendpoint_url = {endpoint}\n")); }
    std::fs::write(&path, text)?;
    println!("Configuration saved to {}", path.display());
    Ok(())
}

pub fn build_filter(global: &GlobalOpts, personality: Personality) -> Result<FilterEngine> {
    let mode = if personality == Personality::S3cmd { FilterMode::S3cmd } else { FilterMode::S5cmd };
    let mut f = FilterEngine::new(mode);
    for x in &global.exclude { f.add_glob(FilterAction::Exclude, x)?; }
    for x in &global.include { f.add_glob(FilterAction::Include, x)?; }
    for x in &global.rexclude { f.add_regex(FilterAction::Exclude, x)?; }
    for x in &global.rinclude { f.add_regex(FilterAction::Include, x)?; }
    for x in &global.exclude_from { f.load_file(FilterAction::Exclude, false, x)?; }
    for x in &global.include_from { f.load_file(FilterAction::Include, false, x)?; }
    for x in &global.rexclude_from { f.load_file(FilterAction::Exclude, true, x)?; }
    for x in &global.rinclude_from { f.load_file(FilterAction::Include, true, x)?; }
    Ok(f)
}

fn parse_rate_limit(v: &str) -> Option<u64> {
    let lower = v.trim().to_ascii_lowercase();
    let (num, mul) = if let Some(x) = lower.strip_suffix('k') { (x, 1024) } else if let Some(x) = lower.strip_suffix('m') { (x, 1024 * 1024) } else if let Some(x) = lower.strip_suffix('g') { (x, 1024 * 1024 * 1024) } else { (lower.as_str(), 1) };
    num.parse::<u64>().ok().map(|n| n.saturating_mul(mul))
}

fn object_options(global: &GlobalOpts) -> s3jet_s3::ObjectOptions {
    let mut metadata = Vec::new();
    for item in &global.metadata {
        if let Some((k, v)) = item.split_once('=') {
            metadata.push((k.to_string(), v.to_string()));
        }
    }
    let mut extra_headers = Vec::new();
    for item in &global.add_header {
        if let Some((k, v)) = item.split_once(':').or_else(|| item.split_once('=')) {
            extra_headers.push((k.trim().to_string(), v.trim().to_string()));
        }
    }
    let acl = if global.acl_public { Some("public-read".to_string()) } else if global.acl_private { Some("private".to_string()) } else { global.acl.clone() };
    let storage_class = if global.reduced_redundancy { Some("REDUCED_REDUNDANCY".to_string()) } else { global.storage_class.clone() };
    let sse = if global.server_side_encryption { Some("AES256".to_string()) } else { global.sse.clone().filter(|v| !v.is_empty() && v != "true" && v != "false") };
    s3jet_s3::ObjectOptions {
        content_type: global.content_type.clone().or_else(|| global.mime_type.clone()),
        content_encoding: global.content_encoding.clone(),
        content_disposition: global.content_disposition.clone(),
        cache_control: global.cache_control.clone(),
        expires: global.expires.clone(),
        acl,
        storage_class,
        sse,
        sse_kms_key_id: global.sse_kms_key_id.clone(),
        metadata,
        metadata_directive: global.meta_directive.clone(),
        extra_headers,
        version_id: global.version_id.clone(),
    }
}

async fn build_engine(global: &GlobalOpts) -> Result<TransferEngine> {
    let cfg = S3Config::load(
        global.profile.as_deref(),
        global.credentials_file.as_deref(),
        global.config.as_deref(),
        global.no_sign_request,
    )?;
    let endpoint = global.endpoint_url.clone().or(cfg.endpoint_url.clone());
    let region = std::env::var("AWS_REGION").ok().or(cfg.region.clone()).unwrap_or_else(|| "us-east-1".into());
    let mut credentials = if global.no_sign_request {
        None
    } else {
        cfg.credentials.clone().or_else(Credentials::from_env)
    };
    if credentials.is_none() && !global.no_sign_request {
        if let Ok(Some(imds)) = Credentials::from_imdsv2().await {
            credentials = Some(imds);
        }
    }
    let checksum = global.checksum.as_deref().map(str::parse).transpose().map_err(S3JetError::Config)?.unwrap_or_default();
    let transport = TransportConfig {
        concurrency: global.numworkers,
        ca_certs: global.ca_certs.clone().or(cfg.ca_certs_file.clone()),
        client_cert: global.ssl_cert.clone(),
        client_key: global.ssl_key.clone(),
        no_verify_ssl: global.no_verify_ssl || global.no_check_certificate || !cfg.check_ssl_certificate,
        no_check_hostname: global.no_check_hostname || !cfg.check_ssl_hostname,
        no_connection_pooling: global.no_connection_pooling,
    };
    let client_config = S3ClientConfig {
        endpoint_url: endpoint.clone(),
        region,
        credentials,
        no_sign_request: global.no_sign_request,
        signature_v2: global.signature_v2 || cfg.signature_v2,
        max_retries: if global.retry_count == 10 { cfg.max_retries.unwrap_or(10) } else { global.retry_count },
        use_list_objects_v1: global.use_list_objects_v1,
        requester_pays: global.request_payer.is_some() || global.requester_pays || cfg.requester_pays,
        checksum,
        sign_payload: global.sign_payload,
        provider: ProviderCapabilities::for_endpoint(endpoint.as_deref()),
        transport,
    };
    let client = Arc::new(S3Client::new(client_config)?);
    let budget = global.memory_limit.as_deref().map(parse_memory_limit).transpose()?.unwrap_or_else(default_memory_budget);
    let opts = TransferOptions {
        part_size: global.part_size.or(cfg.multipart_chunk_size_mb).map(|mib| mib * 1024 * 1024),
        concurrency: global.concurrency,
        numworkers: global.numworkers,
        dry_run: global.dry_run,
        checksum_verify: true,
        fsync: global.fsync,
        continue_download: global.continue_download,
        continue_put: global.continue_put,
        upload_id: global.upload_id.clone(),
        rate_limit: global.limit_rate.as_deref().and_then(parse_rate_limit).or(cfg.limitrate),
        object_options: object_options(global),
        disable_multipart: global.disable_multipart,
    };
    Ok(TransferEngine::new(client, BufferPool::new(budget), opts))
}

fn positional(command: &Commands) -> &[String] {
    match command {
        Commands::Ls(x) | Commands::Cp(x) | Commands::Mv(x) | Commands::Rm(x) | Commands::Mb(x)
        | Commands::Rb(x) | Commands::Sync(x) | Commands::Du(x) | Commands::Cat(x) | Commands::Pipe(x)
        | Commands::Run(x) | Commands::Select(x) | Commands::Head(x) | Commands::Presign(x)
        | Commands::BucketVersion(x) | Commands::Version(x)
        | Commands::La(x)
        | Commands::Put(x)
        | Commands::Get(x)
        | Commands::Info(x)
        | Commands::Modify(x)
        | Commands::Restore(x)
        | Commands::Fixbucket(x)
        | Commands::Setacl(x)
        | Commands::Setversioning(x)
        | Commands::Setownership(x)
        | Commands::Setblockpublicaccess(x)
        | Commands::Setobjectlegalhold(x)
        | Commands::Setobjectretention(x)
        | Commands::Setpolicy(x)
        | Commands::Getpolicy(x)
        | Commands::Delpolicy(x)
        | Commands::Setcors(x)
        | Commands::Getcors(x)
        | Commands::Delcors(x)
        | Commands::Payer(x)
        | Commands::Accesslog(x)
        | Commands::Settagging(x)
        | Commands::Gettagging(x)
        | Commands::Deltagging(x)
        | Commands::Expire(x)
        | Commands::Setlifecycle(x)
        | Commands::Getlifecycle(x)
        | Commands::Dellifecycle(x)
        | Commands::Setnotification(x)
        | Commands::Getnotification(x)
        | Commands::Delnotification(x)
        | Commands::Multipart(x)
        | Commands::Listmp(x)
        | Commands::Abortmp(x)
        | Commands::Sign(x)
        | Commands::Signurl(x)
        | Commands::WsCreate(x)
        | Commands::WsDelete(x)
        | Commands::WsInfo(x)
        | Commands::Cflist(x)
        | Commands::Cfinfo(x)
        | Commands::Cfcreate(x)
        | Commands::Cfdelete(x)
        | Commands::Cfmodify(x)
        | Commands::Cfinval(x)
        | Commands::Cfinvalinfo(x) => &x.args,
    }
}

pub async fn execute_command(global: Arc<GlobalOpts>, command: Commands, personality: Personality) -> Result<i32> {
    let engine = build_engine(&global).await?;
    execute_command_with_engine(global, command, personality, engine).await
}

async fn execute_command_with_engine(global: Arc<GlobalOpts>, command: Commands, personality: Personality, engine: TransferEngine) -> Result<i32> {
    let started = std::time::Instant::now();
    if matches!(command, Commands::Version(_)) {
        println!("s3jet version {VERSION}");
        return Ok(0);
    }
    let mut args = positional(&command).to_vec();
    if !global.files_from.is_empty() && matches!(&command, Commands::Put(_) | Commands::Cp(_)) {
        let mut files = Vec::new();
        for source in &global.files_from {
            let text = read_batch_source(Some(source.as_str())).await?;
            files.extend(text.lines().map(str::trim).filter(|x| !x.is_empty()).map(str::to_string));
        }
        if let Some(dst) = args.last().cloned() {
            files.push(dst);
            args = files;
        }
    }
    let filter = build_filter(&global, personality)?;
    let mut json_events = Vec::new();
    let result: Result<()> = Box::pin(async {
        match command.clone() {
            Commands::Ls(_) => cmd_ls(&engine, &args, &global, &filter).await?,
            Commands::Cp(_) => { cmd_cp(&engine, &args, &global, &filter).await?; }
            Commands::Mv(_) => {
                let copied = cmd_cp(&engine, &args, &global, &filter).await?;
                if !global.dry_run {
                    if let Some(src) = args.first() {
                        if src.starts_with("s3://") {
                            let uri = require_s3(Some(src), "mv source")?;
                            let targets: Vec<_> = copied.into_iter().map(s3jet_s3::DeleteTarget::new).collect();
                            if !targets.is_empty() {
                                delete_objects_pipelined(engine.client.clone(), &uri.bucket, targets, global.numworkers, global.max_delete).await?;
                            }
                        } else {
                            for path in copied {
                                let p = PathBuf::from(path);
                                if p.is_file() {
                                    std::fs::remove_file(p)?;
                                }
                            }
                        }
                    }
                }
            }
            Commands::Rm(_) => cmd_rm(&engine, &args, &global).await?,
            Commands::Mb(_) => {
                let uri = require_s3(args.first(), "mb requires s3://bucket")?;
                engine.client.create_bucket(&uri.bucket).await?;
                emit(&global, &mut json_events, "mb", &format!("s3://{}", uri.bucket));
            }
            Commands::Rb(_) => {
                let uri = require_s3(args.first(), "rb requires s3://bucket")?;
                if global.force {
                    let objects = expand_s3_objects(&engine, &uri, true).await?;
                    delete_objects_pipelined(engine.client.clone(), &uri.bucket, objects.into_iter().map(|o| s3jet_s3::DeleteTarget { key: o.key, version_id: o.version_id }).collect(), global.numworkers, None).await?;
                }
                engine.client.delete_bucket(&uri.bucket).await?;
                emit(&global, &mut json_events, "rb", &format!("s3://{}", uri.bucket));
            }
            Commands::Sync(_) => {
                if args.len() != 2 { return Err(S3JetError::InvalidUri("sync requires source and destination".into())); }
                let src = endpoint_from_storage(&StorageUrl::parse(&args[0])?)?;
                let dst = endpoint_from_storage(&StorageUrl::parse(&args[1])?)?;
                let mode = if global.size_only || global.if_size_differ { SyncMode::SizeOnly } else if global.check_md5 { SyncMode::CheckMd5 } else if global.skip_existing { SyncMode::SkipExisting } else { SyncMode::Default };
                let st = sync(&engine, &src, &dst, &filter, SyncOptions { delete: global.delete, mode, follow_symlinks: !global.no_follow_symlinks, dry_run: global.dry_run, max_delete: global.max_delete, delete_after: global.delete_after, cache_file: global.cache_file.clone(), preserve: global.preserve && !global.no_preserve, keep_dirs: global.keep_dirs, exit_on_error: global.exit_on_error || global.stop_on_error }).await?;
                extended::cloudfront_invalidate_uploads(&global, &engine, &st.transferred_keys).await?;
                emit(&global, &mut json_events, "sync", &format!("transferred={} deleted={} bytes={}", st.transferred, st.deleted, st.bytes));
            }
            Commands::Du(_) => cmd_du(&engine, &args, &global).await?,
            Commands::Cat(_) => {
                for a in &args {
                    let uri = require_s3(Some(a), "cat requires an S3 URI")?;
                    let objects = expand_s3_objects(&engine, &uri, false).await?;
                    for obj in objects {
                        if filter.allows(&obj.key) {
                            engine.cat_object_to_writer(&uri.bucket, &obj.key, std::io::stdout()).await?;
                        }
                    }
                }
            }
            Commands::Pipe(_) => {
                let uri = require_s3(args.first(), "pipe requires destination s3:// URI")?;
                engine.pipe_upload_stream(tokio::io::stdin(), &uri.bucket, &uri.key).await?;
                emit(&global, &mut json_events, "pipe", &uri.to_string());
            }
            Commands::Run(_) => cmd_run(global.clone(), args.clone(), personality, engine.clone()).await?,
            Commands::Select(_) => {
                let (input_type, uri_arg) = if args.first().is_some_and(|x| matches!(x.as_str(), "csv" | "json" | "parquet")) {
                    (args[0].clone(), args.get(1))
                } else {
                    (global.input_serialization.clone(), args.first())
                };
                let uri = require_s3(uri_arg, "select requires an S3 object URI")?;
                let query = global.query.clone().unwrap_or_else(|| "select * from s3object".into());
                let output_type = global.output_format.clone().unwrap_or_else(|| global.output_serialization.clone());
                let out = engine.client.select_object_content_with_options(&uri.bucket, &uri.key, &query, &input_type, &output_type, &s3jet_s3::SelectOptions { delimiter: global.delimiter.clone(), compression: global.compression.clone(), use_header: global.use_header.clone() }).await?;
                std::io::stdout().write_all(&out.records)?;
            }
            Commands::Head(_) => {
                let uri = require_s3(args.first(), "head requires an S3 URI")?;
                if uri.key.is_empty() {
                    engine.client.head_bucket(&uri.bucket).await?;
                    if global.json { println!("{}", json!({"bucket":format!("s3://{}",uri.bucket)})); } else { println!("bucket: s3://{}", uri.bucket); }
                    return Ok(());
                }
                let h = engine.client.head_object(&uri.bucket, &uri.key, uri.version_id.as_deref()).await?;
                if global.json {
                    println!("{}", serde_json::to_string(&json!({"size":h.size,"etag":h.etag,"last_modified":h.last_modified,"content_type":h.content_type,"metadata":h.metadata,"version_id":h.version_id})).unwrap_or_default());
                } else {
                    println!("size: {}\netag: {}\nlast-modified: {}\ncontent-type: {}", h.size, h.etag.unwrap_or_default(), h.last_modified.unwrap_or_default(), h.content_type.unwrap_or_default());
                }
            }
            Commands::Presign(_) => {
                let uri = require_s3(args.first(), "presign requires an S3 object URI")?;
                let method = global.method.as_deref().unwrap_or("GET").to_ascii_uppercase();
                let expires = global.expire_duration.as_deref().and_then(extended::parse_go_duration).unwrap_or(global.expires_in);
                let query: Vec<_> = global.version_id.clone().or(uri.version_id.clone()).map(|v| vec![("versionId".to_string(), v)]).unwrap_or_default();
                println!("{}", engine.client.presign_with_query(&method, &uri.bucket, &uri.key, expires, &query, false)?);
            }
            Commands::BucketVersion(_) => cmd_bucket_version(&engine, &args, &global).await?,
            Commands::Version(_) => unreachable!(),
            other => extended::cmd_extended(&engine, &other, &args, &global, &filter, &mut json_events).await?,
        }
        Ok(())
    }).await;
    result?;
    if global.json && !json_events.is_empty() {
        println!("{}", serde_json::to_string(&json_events).unwrap_or_default());
    }
    if global.stat {
        eprintln!("elapsed_ms={}", started.elapsed().as_millis());
    }
    Ok(0)
}

async fn cmd_run(global: Arc<GlobalOpts>, args: Vec<String>, personality: Personality, shared_engine: TransferEngine) -> Result<()> {
    let input = read_batch_source(args.first().map(String::as_str)).await?;
    let commands = parse_batch(&input)?;
    let permits = Arc::new(tokio::sync::Semaphore::new(global.numworkers.max(1)));
    let jobs = commands.into_iter().map(|line| {
        let global = global.clone();
        let shared_engine = shared_engine.clone();
        let permits = permits.clone();
        async move {
            let _permit = permits.acquire().await.map_err(|_| S3JetError::Aborted("run scheduler closed".into()))?;
            let mut argv = vec!["s3jet".to_string()];
            argv.extend(line.argv);
            let argv = normalize_args(personality, argv);
            let parsed = Cli::try_parse_from(&argv).map_err(|e| S3JetError::Config(e.to_string()))?;
            let Some(cmd) = parsed.command else { return Err(S3JetError::Config(format!("empty batch command on line {}", line.line_number))); };
            let mut merged = parsed.global;
            merged.endpoint_url = merged.endpoint_url.or(global.endpoint_url.clone());
            merged.no_sign_request = merged.no_sign_request || global.no_sign_request;
            merged.numworkers = global.numworkers;
            merged.retry_count = global.retry_count;
            Box::pin(execute_command_with_engine(Arc::new(merged), cmd, personality, shared_engine.clone())).await.map(|_| ())
        }
    });
    for result in futures::future::join_all(jobs).await {
        result?;
    }
    Ok(())
}

pub(crate) fn emit(global: &GlobalOpts, events: &mut Vec<serde_json::Value>, op: &str, text: &str) {
    if global.json {
        events.push(json!({"operation":op,"message":text,"success":true}));
    } else {
        println!("{op} {text}");
    }
}

pub(crate) fn require_s3(value: Option<&String>, msg: &str) -> Result<S3Uri> {
    let value = value.ok_or_else(|| S3JetError::InvalidUri(msg.into()))?;
    S3Uri::parse(value)
}

pub(crate) async fn list_all(client: &S3Client, bucket: &str, prefix: &str) -> Result<Vec<s3jet_s3::xml::ObjectInfo>> {
    let mut out = Vec::new();
    let mut token = None;
    let mut marker = None;
    loop {
        let page = if client.config.use_list_objects_v1 {
            client.list_objects_v1(bucket, prefix, None, Some(1000), marker.as_deref()).await?
        } else {
            client.list_objects_v2(bucket, prefix, None, Some(1000), token.as_deref(), None).await?
        };
        let last_key = page.objects.last().map(|o| o.key.clone());
        for obj in page.objects { out.push(obj); }
        if !page.is_truncated { break; }
        if client.config.use_list_objects_v1 {
            let next = page.next_marker.or(last_key);
            if next.is_none() || next == marker {
                return Err(S3JetError::Xml("truncated listing did not provide a new marker".into()));
            }
            marker = next;
        } else {
            let next = page.next_continuation_token;
            if next.is_none() || next == token {
                return Err(S3JetError::Xml("truncated listing did not provide a new continuation token".into()));
            }
            token = next;
        }
    }
    Ok(out)
}

pub(crate) async fn expand_s3_objects(engine: &TransferEngine, uri: &S3Uri, prefix_when_no_wildcard: bool) -> Result<Vec<s3jet_s3::xml::ObjectInfo>> {
    if let Some(w) = uri.wildcard() {
        let all = list_all(&engine.client, &uri.bucket, &w.prefix).await?;
        Ok(all.into_iter().filter(|o| w.is_match(&o.key)).collect())
    } else if prefix_when_no_wildcard || uri.key.ends_with('/') {
        list_all(&engine.client, &uri.bucket, &uri.key).await
    } else {
        let h = engine.client.head_object(&uri.bucket, &uri.key, uri.version_id.as_deref()).await?;
        Ok(vec![s3jet_s3::xml::ObjectInfo { key: uri.key.clone(), size: h.size, etag: h.etag, last_modified: h.last_modified, ..Default::default() }])
    }
}

fn write_ls_object<W: std::io::Write>(out: &mut W, bucket: &str, obj: s3jet_s3::xml::ObjectInfo, global: &GlobalOpts) -> Result<()> {
    let name = if global.full_path { format!("s3://{}/{}", bucket, obj.key) } else { obj.key.clone() };
    if global.json {
        writeln!(out, "{}", json!({"key":obj.key,"size":obj.size,"etag":obj.etag,"last_modified":obj.last_modified}))?;
    } else {
        let size = if global.humanize { humanize_bytes(obj.size) } else { obj.size.to_string() };
        if global.long_listing {
            writeln!(out, "{} {} {} {}", obj.last_modified.unwrap_or_default(), size, obj.etag.unwrap_or_default(), name)?;
        } else {
            writeln!(out, "{} {}", size, name)?;
        }
    }
    Ok(())
}

async fn cmd_ls(engine: &TransferEngine, args: &[String], global: &GlobalOpts, filter: &FilterEngine) -> Result<()> {
    let target = args.first().map(String::as_str).unwrap_or("s3://");
    if target == "s3://" || target == "s3:" {
        for b in engine.client.list_buckets().await? {
            if global.json { println!("{}", json!({"bucket":b.name,"creation_date":b.creation_date})); } else { println!("s3://{}", b.name); }
        }
        return Ok(());
    }
    if !target.starts_with("s3://") {
        let root = PathBuf::from(target);
        for obj in walk_local(&root, true)? {
            let rel = obj.relative.to_string_lossy().replace('\\', "/");
            if filter.allows(&rel) { println!("{} {}", obj.size, obj.path.display()); }
        }
        return Ok(());
    }
    let uri = S3Uri::parse_with_raw(target, global.raw)?;
    let mut out = std::io::BufWriter::new(std::io::stdout());
    if uri.has_wildcard() {
        for obj in expand_s3_objects(engine, &uri, false).await? {
            if filter.allows(&obj.key) {
                write_ls_object(&mut out, &uri.bucket, obj, global)?;
            }
        }
    } else {
        let delimiter = if uri.key.is_empty() && !global.recursive { Some("/") } else { None };
        let mut token = None;
        let mut marker = None;
        loop {
            let page = if engine.client.config.use_list_objects_v1 {
                engine.client.list_objects_v1(&uri.bucket, &uri.key, delimiter, Some(1000), marker.as_deref()).await?
            } else {
                engine.client.list_objects_v2(&uri.bucket, &uri.key, delimiter, Some(1000), token.as_deref(), None).await?
            };
            for p in page.common_prefixes {
                writeln!(out, "DIR s3://{}/{}", uri.bucket, p)?;
            }
            let last_key = page.objects.last().map(|o| o.key.clone());
            for obj in page.objects {
                if filter.allows(&obj.key) {
                    write_ls_object(&mut out, &uri.bucket, obj, global)?;
                }
            }
            if !page.is_truncated { break; }
            if engine.client.config.use_list_objects_v1 {
                let next = page.next_marker.or(last_key);
                if next.is_none() || next == marker {
                    return Err(S3JetError::Xml("truncated listing did not provide a new marker".into()));
                }
                marker = next;
            } else {
                let next = page.next_continuation_token;
                if next.is_none() || next == token {
                    return Err(S3JetError::Xml("truncated listing did not provide a new continuation token".into()));
                }
                token = next;
            }
        }
    }
    out.flush()?;
    Ok(())
}

async fn cmd_du(engine: &TransferEngine, args: &[String], global: &GlobalOpts) -> Result<()> {
    let target = args.first().map(String::as_str).unwrap_or("s3://");
    if target == "s3://" {
        let mut total = 0u64;
        for b in engine.client.list_buckets().await? {
            for o in list_all(&engine.client, &b.name, "").await? { total += o.size; }
        }
        println!("{total}");
        return Ok(());
    }
    let uri = require_s3(args.first(), "du requires an S3 URI")?;
    let wildcard = uri.wildcard();
    let prefix = wildcard.as_ref().map(|w| w.prefix.as_str()).unwrap_or(uri.key.as_str());
    let mut token = None;
    let mut marker = None;
    let mut total = 0u64;
    let mut count = 0u64;
    loop {
        let page = if engine.client.config.use_list_objects_v1 {
            engine.client.list_objects_v1(&uri.bucket, prefix, None, Some(1000), marker.as_deref()).await?
        } else {
            engine.client.list_objects_v2(&uri.bucket, prefix, None, Some(1000), token.as_deref(), None).await?
        };
        let last_key = page.objects.last().map(|o| o.key.clone());
        for obj in page.objects {
            if wildcard.as_ref().is_none_or(|w| w.is_match(&obj.key)) {
                total += obj.size;
                count += 1;
            }
        }
        if !page.is_truncated { break; }
        if engine.client.config.use_list_objects_v1 {
            let next = page.next_marker.or(last_key);
            if next.is_none() || next == marker {
                return Err(S3JetError::Xml("truncated listing did not provide a new marker".into()));
            }
            marker = next;
        } else {
            let next = page.next_continuation_token;
            if next.is_none() || next == token {
                return Err(S3JetError::Xml("truncated listing did not provide a new continuation token".into()));
            }
            token = next;
        }
    }
    if global.json { println!("{}", json!({"bytes":total,"objects":count})); } else if global.humanize { println!("{}", humanize_bytes(total)); } else { println!("{total}"); }
    Ok(())
}

fn humanize_bytes(size: u64) -> String {
    const UNITS: &[&str] = &["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = size as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 { format!("{size}B") } else { format!("{value:.1}{}", UNITS[unit]) }
}

fn guess_mime_type(path: &std::path::Path, default: Option<&str>) -> Option<String> {
    let mime = match path.extension().and_then(|x| x.to_str()).unwrap_or_default().to_ascii_lowercase().as_str() {
        "html" | "htm" => "text/html",
        "css" => "text/css",
        "csv" => "text/csv",
        "txt" | "log" => "text/plain",
        "json" => "application/json",
        "xml" => "application/xml",
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "svg" => "image/svg+xml",
        "js" => "application/javascript",
        "zip" => "application/zip",
        "gz" => "application/gzip",
        "parquet" => "application/vnd.apache.parquet",
        _ => default?,
    };
    Some(mime.to_string())
}

fn source_name(key_or_path: &str) -> String {
    key_or_path.trim_end_matches(['/', '\\']).rsplit(['/', '\\']).next().unwrap_or(key_or_path).to_string()
}

fn destination_key(dst: &S3Uri, src_name: &str, multiple: bool) -> String {
    if multiple {
        if dst.key.is_empty() || dst.key.ends_with('/') {
            format!("{}{}", dst.key, src_name)
        } else {
            format!("{}/{}", dst.key, src_name)
        }
    } else if dst.key.ends_with('/') || dst.key.is_empty() {
        format!("{}{}", dst.key, src_name)
    } else {
        dst.key.clone()
    }
}

pub(crate) async fn cmd_cp(engine: &TransferEngine, args: &[String], global: &GlobalOpts, filter: &FilterEngine) -> Result<Vec<String>> {
    if args.len() < 2 { return Err(S3JetError::InvalidUri("cp requires source and destination".into())); }
    let src_s = &args[0];
    let dst_s = &args[1];
    if src_s == "-" {
        let dst = require_s3(Some(dst_s), "cp destination must be S3 when source is stdin")?;
        engine.pipe_upload_stream(tokio::io::stdin(), &dst.bucket, &dst.key).await?;
        return Ok(vec![dst.key]);
    }
    let src = StorageUrl::parse(src_s)?;
    let dst = StorageUrl::parse(dst_s)?;
    let copied = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    match (src, dst) {
        (StorageUrl::Local(lp), StorageUrl::S3(du)) => {
            let mut files = Vec::new();
            if src_s == "*" {
                for entry in std::fs::read_dir(".")? {
                    let entry = entry?;
                    if entry.file_type()?.is_file() {
                        let path = entry.path();
                        files.push((path.clone(), source_name(&path.to_string_lossy()), entry.metadata()?.len()));
                    }
                }
            } else if lp.0.is_dir() {
                if !global.recursive { return Err(S3JetError::InvalidUri("directory copy requires --recursive".into())); }
                for x in walk_local(&lp.0, !global.no_follow_symlinks)? {
                    files.push((x.path.clone(), x.relative.to_string_lossy().replace('\\', "/"), x.size));
                }
            } else {
                files.push((lp.0.clone(), source_name(&lp.0.to_string_lossy()), std::fs::metadata(&lp.0)?.len()));
            }
            files.retain(|(_, rel, _)| filter.allows(rel));
            let multiple = files.len() > 1;
            let gpg = global.encrypt.then(|| s3jet_engine::GpgAdapter::new(global.gpg_command.clone(), global.gpg_passphrase.clone()));
            let guess_mime = global.guess_mime_type;
            let global_preserve = global.preserve && !global.no_preserve;
            let default_mime = global.default_mime_type.clone();
            let encoding_exts: Vec<String> = global.add_encoding_exts.iter().flat_map(|v| v.split(',')).map(|x| x.trim().trim_start_matches('.').to_ascii_lowercase()).filter(|x| !x.is_empty()).collect();
            let slots = Arc::new(tokio::sync::Semaphore::new(global.numworkers.max(1)));
            let mut jobs = FuturesUnordered::new();
            for (path, rel, size) in files {
                let object_name = if global.flatten { source_name(&rel) } else { rel.clone() };
                let key = destination_key(&du, &object_name, multiple);
                if global.no_clobber || global.if_size_differ || global.if_source_newer {
                    if let Ok(remote) = engine.client.head_object(&du.bucket, &key, None).await {
                        if global.no_clobber { continue; }
                        if global.if_size_differ && std::fs::metadata(&path).map(|m| m.len()).unwrap_or(u64::MAX) == remote.size { continue; }
                        if global.if_source_newer {
                            let local_mtime = std::fs::metadata(&path).and_then(|m| m.modified()).ok().and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok()).map(|d| d.as_secs() as i64);
                            let remote_mtime = remote.last_modified.as_deref().and_then(s3jet_engine::parse_s3_time);
                            if local_mtime.zip(remote_mtime).is_some_and(|(local, remote)| local <= remote) { continue; }
                        }
                    }
                }
                let mut engine = engine.clone();
                let bucket = du.bucket.clone();
                let gpg = gpg.clone();
                let default_mime = default_mime.clone();
                let encoding_exts = encoding_exts.clone();
                let copied_task = copied.clone();
                let slot = slots.clone().acquire_owned().await.map_err(|_| S3JetError::Aborted("copy scheduler closed".into()))?;
                jobs.push(tokio::spawn(async move {
                    let _slot = slot;
                    let ext = path.extension().and_then(|x| x.to_str()).map(|x| x.to_ascii_lowercase());
                    let encode_ext = ext.as_deref().is_some_and(|x| encoding_exts.iter().any(|e| e == x));
                    if engine.opts.object_options.content_type.is_none() && (guess_mime || default_mime.is_some() || encode_ext) {
                        engine.opts.object_options.content_type = guess_mime_type(&path, default_mime.as_deref());
                    }
                    if encode_ext {
                        let ct = engine.opts.object_options.content_type.get_or_insert_with(|| "text/plain".to_string());
                        if !ct.to_ascii_lowercase().contains("charset=") {
                            ct.push_str("; charset=UTF-8");
                        }
                    }
                    if global_preserve {
                        if let Ok(meta) = std::fs::metadata(&path) {
                            let mtime = meta.modified().ok().and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok()).map(|d| d.as_secs()).unwrap_or(0);
                            let mode = if meta.permissions().readonly() { 444 } else { 666 };
                            engine.opts.object_options.metadata.push(("s3cmd-attrs".into(), format!("uid:0/gid:0/mode:{mode}/mtime:{mtime}")));
                        }
                    }
                    let source_name = path.to_string_lossy().into_owned();
                    let result = if let Some(gpg) = gpg {
                        engine.opts.object_options.metadata.push(("s3tools-gpgenc".into(), "AES256".into()));
                        let plain = tokio::fs::read(&path).await?;
                        let encrypted = gpg.encrypt(Bytes::from(plain)).await?;
                        engine.pipe_upload(encrypted, &bucket, &key).await
                    } else {
                        engine.upload_file_with_size(path, &bucket, &key, Some(size)).await
                    };
                    if result.is_ok() {
                        copied_task.lock().expect("copy tracker lock").push(source_name);
                    }
                    result
                }));
            }
            let mut first_error: Option<S3JetError> = None;
            while let Some(j) = jobs.next().await {
                let outcome = match j {
                    Ok(result) => result,
                    Err(e) => Err(S3JetError::Io(std::io::Error::other(e.to_string()))),
                };
                if let Err(e) = outcome {
                    if global.exit_on_error || global.stop_on_error { return Err(e); }
                    if first_error.is_none() { first_error = Some(e); }
                }
            }
            if let Some(e) = first_error { return Err(e); }
            if global.keep_dirs && !global.dry_run && lp.0.is_dir() {
                for dir in walk_local_dirs(&lp.0, !global.no_follow_symlinks)? {
                    let rel = dir.to_string_lossy().replace('\\', "/");
                    if !filter.allows(&rel) { continue; }
                    let mut key = if du.key.is_empty() || du.key.ends_with('/') { format!("{}{}", du.key, rel) } else { format!("{}/{}", du.key, rel) };
                    if !key.ends_with('/') { key.push('/'); }
                    engine.client.put_object_with_options(&du.bucket, &key, Bytes::new(), &engine.opts.object_options).await?;
                }
            }
        }
        (StorageUrl::S3(su), StorageUrl::Local(ld)) => {
            let objects: Vec<_> = expand_s3_objects(engine, &su, su.key.ends_with('/')).await?
                .into_iter()
                .filter(|obj| filter.allows(&obj.key))
                .collect();
            if objects.is_empty() && !su.has_wildcard() { return Err(S3JetError::InvalidUri(format!("no such object: {su}"))); }
            let multiple = objects.len() > 1;
            let gpg = s3jet_engine::GpgAdapter::new(global.gpg_command.clone(), global.gpg_passphrase.clone());
            let preserve = global.preserve && !global.no_preserve;
            let decrypt = global.encrypt;
            let slots = Arc::new(tokio::sync::Semaphore::new(global.numworkers.max(1)));
            let destination_is_dir = ld.0.is_dir();
            let mut jobs = FuturesUnordered::new();
            for obj in objects {
                let mut rel = if let Some(w) = su.wildcard() { obj.key.strip_prefix(&w.prefix).unwrap_or(&obj.key).to_string() } else if multiple || su.key.ends_with('/') { obj.key.strip_prefix(&su.key).unwrap_or(&obj.key).trim_start_matches('/').to_string() } else { source_name(&obj.key) };
                if global.flatten { rel = source_name(&rel); }
                let dest = if destination_is_dir || multiple || dst_s.ends_with('/') || dst_s.ends_with('\\') { safe_destination(&ld.0, &rel)? } else { ld.0.clone() };
                if global.no_clobber && dest.exists() { continue; }
                let engine = engine.clone();
                let bucket = su.bucket.clone();
                let gpg = gpg.clone();
                let copied_task = copied.clone();
                let dry_run = global.dry_run;
                let slot = slots.clone().acquire_owned().await.map_err(|_| S3JetError::Aborted("copy scheduler closed".into()))?;
                jobs.push(tokio::spawn(async move {
                    let _slot = slot;
                    let key = obj.key.clone();
                    let stats = engine.download_object(&bucket, &key, dest.clone(), Some(obj.size), obj.etag.as_deref()).await?;
                    if !dry_run && (preserve || decrypt) {
                        let head = engine.client.head_object(&bucket, &key, None).await?;
                        if head.metadata.iter().any(|(k, _)| k == "s3tools-gpgenc") {
                            let encrypted = tokio::fs::read(&dest).await?;
                            let plain = gpg.decrypt(Bytes::from(encrypted)).await?;
                            tokio::fs::write(&dest, plain).await?;
                        }
                        if preserve {
                            if let Some((_, attrs)) = head.metadata.iter().find(|(k, _)| k == "s3cmd-attrs") {
                                if let Some(part) = attrs.split('/').find(|x| x.starts_with("mtime:")) {
                                    if let Ok(secs) = part.trim_start_matches("mtime:").parse::<u64>() {
                                        let time = std::time::UNIX_EPOCH + std::time::Duration::from_secs(secs);
                                        let file = std::fs::File::options().write(true).open(&dest)?;
                                        file.set_modified(time)?;
                                    }
                                }
                            }
                        }
                    }
                    copied_task.lock().expect("copy tracker lock").push(key);
                    Ok::<s3jet_engine::TransferStats, S3JetError>(stats)
                }));
            }
            let mut first_error: Option<S3JetError> = None;
            while let Some(j) = jobs.next().await {
                let outcome = match j {
                    Ok(result) => result,
                    Err(e) => Err(S3JetError::Io(std::io::Error::other(e.to_string()))),
                };
                if let Err(e) = outcome {
                    if global.exit_on_error || global.stop_on_error { return Err(e); }
                    if first_error.is_none() { first_error = Some(e); }
                }
            }
            if let Some(e) = first_error { return Err(e); }
        }
        (StorageUrl::S3(su), StorageUrl::S3(du)) => {
            let objects: Vec<_> = expand_s3_objects(engine, &su, su.key.ends_with('/')).await?
                .into_iter()
                .filter(|obj| filter.allows(&obj.key))
                .collect();
            let multiple = objects.len() > 1;
            let slots = Arc::new(tokio::sync::Semaphore::new(global.numworkers.max(1)));
            let mut jobs = FuturesUnordered::new();
            for obj in objects {
                let mut name = if multiple || su.key.ends_with('/') { obj.key.strip_prefix(&su.key).unwrap_or(&obj.key).trim_start_matches('/').to_string() } else { source_name(&obj.key) };
                if global.flatten { name = source_name(&name); }
                let key = destination_key(&du, &name, multiple);
                let engine = engine.clone();
                let sb = su.bucket.clone();
                let db = du.bucket.clone();
                let copied_task = copied.clone();
                let slot = slots.clone().acquire_owned().await.map_err(|_| S3JetError::Aborted("copy scheduler closed".into()))?;
                jobs.push(tokio::spawn(async move {
                    let _slot = slot;
                    let source_key = obj.key.clone();
                    let result = engine.copy_object(&sb, &obj.key, &db, &key).await;
                    if result.is_ok() {
                        copied_task.lock().expect("copy tracker lock").push(source_key);
                    }
                    result
                }));
            }
            let mut first_error: Option<S3JetError> = None;
            while let Some(j) = jobs.next().await {
                let outcome = match j {
                    Ok(result) => result,
                    Err(e) => Err(S3JetError::Io(std::io::Error::other(e.to_string()))),
                };
                if let Err(e) = outcome {
                    if global.exit_on_error || global.stop_on_error { return Err(e); }
                    if first_error.is_none() { first_error = Some(e); }
                }
            }
            if let Some(e) = first_error { return Err(e); }
        }
        (StorageUrl::Local(a), StorageUrl::Local(b)) => {
            if global.dry_run {
                if a.0.is_dir() && !global.recursive { return Err(S3JetError::InvalidUri("directory copy requires --recursive".into())); }
            } else if a.0.is_dir() {
                if !global.recursive { return Err(S3JetError::InvalidUri("directory copy requires --recursive".into())); }
                for x in walk_local(&a.0, true)? {
                    let dst = b.0.join(&x.relative);
                    if let Some(p) = dst.parent() { std::fs::create_dir_all(p)?; }
                    std::fs::copy(&x.path, dst)?;
                }
            } else {
                let dst = if b.0.is_dir() { b.0.join(source_name(&a.0.to_string_lossy())) } else { b.0 };
                if let Some(p) = dst.parent() { std::fs::create_dir_all(p)?; }
                std::fs::copy(&a.0, dst)?;
            }
        }
    }
    Ok(std::mem::take(&mut *copied.lock().expect("copy tracker lock")))
}

pub(crate) async fn cmd_rm(engine: &TransferEngine, args: &[String], global: &GlobalOpts) -> Result<()> {
    if args.is_empty() { return Err(S3JetError::InvalidUri("rm requires at least one URI".into())); }
    for a in args {
        let uri = require_s3(Some(a), "rm currently requires S3 URIs")?;
        if !uri.has_wildcard() && !global.recursive && !uri.key.ends_with('/') {
            if global.dry_run {
                println!("rm s3://{}/{}", uri.bucket, uri.key);
            } else {
                engine.client.delete_object(&uri.bucket, &uri.key, uri.version_id.as_deref()).await?;
            }
            continue;
        }
        let objects = expand_s3_objects(engine, &uri, uri.key.ends_with('/')).await?;
        let keys: Vec<s3jet_s3::DeleteTarget> = objects.into_iter().map(|o| s3jet_s3::DeleteTarget { key: o.key, version_id: o.version_id }).collect();
        if global.dry_run {
            for key in &keys {
                println!("rm s3://{}/{}", uri.bucket, key.key);
            }
            continue;
        }
        let st = delete_objects_pipelined(engine.client.clone(), &uri.bucket, keys, global.numworkers, global.max_delete).await?;
        if !st.errors.is_empty() { return Err(S3JetError::Aborted(st.errors.join("; "))); }
    }
    Ok(())
}

async fn cmd_bucket_version(engine: &TransferEngine, args: &[String], global: &GlobalOpts) -> Result<()> {
    if args.is_empty() { return Err(S3JetError::InvalidUri("bucket-version requires arguments".into())); }
    let (action, bucket, state) = if let Some(set) = &global.set {
        ("set", args[0].clone(), Some(set.clone()))
    } else if args[0] == "show" || args[0] == "set" {
        if args.len() < 2 { return Err(S3JetError::InvalidUri("missing bucket".into())); }
        (args[0].as_str(), args[1].clone(), args.get(2).cloned())
    } else {
        ("show", args[0].clone(), None)
    };
    let uri = S3Uri::parse(&bucket)?;
    match action {
        "show" => println!("{}", engine.client.get_bucket_versioning(&uri.bucket).await?),
        "set" => {
            let state = state.ok_or_else(|| S3JetError::InvalidUri("missing versioning state".into()))?;
            let enabled = matches!(state.to_ascii_lowercase().as_str(), "enabled" | "enable" | "on" | "true");
            engine.client.put_bucket_versioning(&uri.bucket, enabled).await?;
        }
        _ => return Err(S3JetError::InvalidUri(format!("unknown bucket-version action {action}"))),
    }
    Ok(())
}

fn print_completion(shell: &str) {
    match shell {
        "bash" => println!("complete -W 'ls cp mv rm del mb rb sync du cat pipe run select head presign bucket-version version' s3jet"),
        "zsh" => println!("#compdef s3jet\n_arguments '1:command:(ls cp mv rm del mb rb sync du cat pipe run select head presign bucket-version version)'"),
        "fish" => println!("complete -c s3jet -f -a 'ls cp mv rm del mb rb sync du cat pipe run select head presign bucket-version version'"),
        "pwsh" | "powershell" => {
            let script = r#"Register-ArgumentCompleter -Native -CommandName s3jet -ScriptBlock { param($wordToComplete) 'ls','cp','mv','rm','del','mb','rb','sync','du','cat','pipe','run','select','head','presign','bucket-version','version' | Where-Object { $_ -like "$wordToComplete*" } }"#;
            println!("{script}");
        }
        _ => eprintln!("unsupported shell {shell}; supported: bash, zsh, fish, pwsh"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use s3jet_core::sanitize_relative_path;
    use std::path::Path;

    #[test]
    fn positional_accessor() {
        let c = Commands::Ls(PositionalArgs { args: vec!["s3://x".into()] });
        assert_eq!(positional(&c), &["s3://x".to_string()]);
    }

    #[test]
    fn destination_names() {
        let d = S3Uri::parse("s3://b/prefix/").unwrap();
        assert_eq!(destination_key(&d, "x", false), "prefix/x");
    }

    #[test]
    fn sanitizes_download_name() {
        assert!(sanitize_relative_path("../x").is_err());
    }

    #[test]
    fn atomic_temp_path_is_unique() {
        let a = s3jet_engine::unique_temp_path(Path::new("x.bin"));
        assert!(a.to_string_lossy().contains(".s3jet.tmp."));
    }
}
