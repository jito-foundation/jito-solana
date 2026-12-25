use {
    crate::admin_rpc_service,
    clap::{App, Arg, ArgMatches, SubCommand},
    jsonrpc_core_client::TypedClient,
    solana_core::bam_discovery::{BamUrl, is_registry_url},
    std::path::Path,
    thiserror::Error,
    tonic::transport::Endpoint,
    url::{ParseError, Url},
};

#[derive(Error, Debug, PartialEq)]
pub enum BamUrlError {
    #[error("--bam-direct needs a non-empty --bam-url")]
    EmptyDirect,
    #[error("BAM Invalid URL format: {url}: {source}")]
    InvalidUrlFormat { url: String, source: ParseError },
    #[error("BAM URL unsupported scheme '{scheme}', only http and https are allowed")]
    UnsupportedScheme { scheme: String },
    #[error("BAM URL {url} is not a valid gRPC endpoint: {reason}")]
    InvalidEndpoint { url: String, reason: String },
}

const DEFAULT_BAM_URL_SCHEME: &str = "http";
const DEFAULT_BAM_HTTP_PORT: u16 = 50055;
const DEFAULT_BAM_HTTPS_PORT: u16 = 50056;

/// Empty or whitespace-only disables BAM.
pub fn parse_bam_url(url: Option<&str>) -> Result<Option<String>, BamUrlError> {
    url.map(str::trim)
        .filter(|url| !url.is_empty())
        .map(normalize_bam_url)
        .transpose()
}

/// A URL with a path is the registry's node list, which is an ordinary HTTP(S)
/// document and keeps the port it was given. A bare host names one node, where a
/// missing scheme defaults to HTTP and an omitted port to 50055 for HTTP or 50056
/// for HTTPS. Explicit ports must be non-zero.
pub fn normalize_bam_url(url_str: &str) -> Result<String, BamUrlError> {
    let url_str = url_str.trim();
    let parse_target = if url_str.contains("://") {
        url_str.to_owned()
    } else {
        format!("{DEFAULT_BAM_URL_SCHEME}://{url_str}")
    };
    let url = Url::parse(&parse_target).map_err(|source| BamUrlError::InvalidUrlFormat {
        url: url_str.to_owned(),
        source,
    })?;
    let default_port = if parse_target.starts_with("http://") {
        DEFAULT_BAM_HTTP_PORT
    } else if parse_target.starts_with("https://") {
        DEFAULT_BAM_HTTPS_PORT
    } else {
        return Err(BamUrlError::UnsupportedScheme {
            scheme: parse_target
                .split_once("://")
                .map_or("", |(scheme, _)| scheme)
                .to_owned(),
        });
    };
    if url.port() == Some(0) {
        return Err(BamUrlError::InvalidUrlFormat {
            url: url_str.to_owned(),
            source: ParseError::InvalidPort,
        });
    }

    if is_registry_url(&url) {
        return Ok(parse_target);
    }

    let endpoint = Endpoint::from_shared(parse_target.clone()).map_err(|err| {
        BamUrlError::InvalidEndpoint {
            url: parse_target.clone(),
            reason: err.to_string(),
        }
    })?;
    // Unlike `Url::port`, this keeps explicit scheme-default ports like 80 and 443.
    if endpoint.uri().port_u16().is_some() {
        return Ok(parse_target);
    }
    // An http(s) URI always has an authority, and it is a slice of `parse_target`.
    let authority = endpoint.uri().authority().unwrap().as_str();
    let authority_end = parse_target.find("://").unwrap() + 3 + authority.len();
    Ok(format!(
        "{}:{default_port}{}",
        parse_target[..authority_end].trim_end_matches(':'),
        &parse_target[authority_end..]
    ))
}

pub fn argument() -> Arg<'static, 'static> {
    Arg::with_name("bam_url")
        .long("bam-url")
        .min_values(0)
        .max_values(1)
        .help(
            "URL of a BAM Node, or of a BAM Registry node list to pick one by discovery. On \
             mainnet and testnet a node URL is replaced by the cluster's registry unless \
             --bam-direct is set. Leave empty to disable BAM.",
        )
        .takes_value(true)
}

pub fn direct_argument() -> Arg<'static, 'static> {
    Arg::with_name("bam_direct")
        .long("bam-direct")
        .requires("bam_url")
        .help(
            "Connect to the node at --bam-url instead of the cluster's BAM registry. Requires a \
             non-empty --bam-url. Has no effect on registry URLs.",
        )
}

pub(crate) fn parse_bam_config(
    url: Option<&str>,
    direct: bool,
) -> Result<Option<BamUrl>, BamUrlError> {
    match parse_bam_url(url)? {
        Some(url) => Ok(Some(BamUrl { url, direct })),
        None if direct => Err(BamUrlError::EmptyDirect),
        None => Ok(None),
    }
}

pub fn bam_url(matches: &ArgMatches) -> Result<Option<BamUrl>, BamUrlError> {
    parse_bam_config(
        matches.value_of("bam_url"),
        matches.is_present("bam_direct"),
    )
}

pub fn command<'a>() -> App<'a, 'a> {
    SubCommand::with_name("set-bam-config")
        .about("Set configuration for connection to a BAM node")
        .arg(argument())
        .arg(direct_argument())
}

pub fn execute(subcommand_matches: &ArgMatches, ledger_path: &Path) -> crate::commands::Result<()> {
    if !subcommand_matches.is_present("bam_url") {
        return Ok(());
    }
    let config = bam_url(subcommand_matches).map_err(Box::<dyn std::error::Error>::from)?;
    let () = admin_rpc_service::runtime().block_on(async {
        let client = admin_rpc_service::connect_as::<TypedClient>(ledger_path).await?;
        // Older validators reject a second argument, even false or null.
        match config {
            Some(BamUrl { url, direct: true }) => {
                client.call_method("setBamUrl", "()", (url, true)).await
            }
            other => {
                client
                    .call_method("setBamUrl", "()", (other.map(|bam| bam.url),))
                    .await
            }
        }
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use {super::*, test_case::test_case};

    fn create_test_matches(bam_url: Option<&str>) -> ArgMatches<'_> {
        let app = clap::App::new("test-app").arg(argument());
        let args = bam_url.map_or(vec!["test-app"], |url| vec!["test-app", "--bam-url", url]);
        app.get_matches_from(args)
    }

    #[test_case(&["--bam-url", "ams.mainnet.bam.jito.wtf"], Some(false) ; "registry by default")]
    #[test_case(&["--bam-url", "ams.mainnet.bam.jito.wtf", "--bam-direct"], Some(true) ; "direct when asked")]
    #[test_case(&["--bam-url", ""], None ; "empty disables BAM")]
    fn test_bam_url_direct(args: &[&str], direct: Option<bool>) {
        let app = clap::App::new("test-app")
            .arg(argument())
            .arg(direct_argument());
        let matches = app.get_matches_from([&["test-app"], args].concat());
        assert_eq!(
            bam_url(&matches).unwrap().map(|bam_url| bam_url.direct),
            direct
        );
    }

    #[test_case(&["--bam-url", "--bam-direct"] ; "missing value")]
    #[test_case(&["--bam-url", "", "--bam-direct"] ; "empty value")]
    #[test_case(&["--bam-url", "  ", "--bam-direct"] ; "whitespace")]
    fn test_bam_direct_requires_nonempty_url(args: &[&str]) {
        let matches = command().get_matches_from([&["set-bam-config"], args].concat());
        assert!(bam_url(&matches).is_err());
    }

    // HTTP URLs
    #[test_case("http://localhost:8080", "http://localhost:8080")]
    #[test_case("http://[::1]", "http://[::1]:50055")]
    // HTTPS URLs
    #[test_case("https://localhost:8081", "https://localhost:8081")]
    #[test_case("https://[2001:db8::1]", "https://[2001:db8::1]:50056")]
    // Missing schemes default to HTTP
    #[test_case("localhost:8080", "http://localhost:8080")]
    #[test_case("localhost", "http://localhost:50055")]
    // Registry URLs keep their path and get no default port
    #[test_case(
        "https://dev.testnet.registry.bam.jito.wtf/v1/nodes",
        "https://dev.testnet.registry.bam.jito.wtf/v1/nodes"
    )]
    #[test_case("http://localhost:9000/nodes.json", "http://localhost:9000/nodes.json")]
    #[test_case("[fe80::1]:8080/ba/da/m", "http://[fe80::1]:8080/ba/da/m")]
    #[test_case("http://bam:8080/dot/slash/", "http://bam:8080/dot/slash/")]
    #[test_case("bam/badam", "http://bam/badam")]
    fn test_extract_bam_url_success(input: &str, expected: &str) {
        let matches = create_test_matches(Some(input));
        assert_eq!(
            parse_bam_url(matches.value_of("bam_url"))
                .unwrap()
                .as_deref(),
            Some(expected)
        );
    }

    // BAM defaults and explicit scheme defaults
    #[test_case("http://bam.example.com", "http://bam.example.com:50055", 50055 ; "http omitted")]
    #[test_case("https://bam.example.com", "https://bam.example.com:50056", 50056 ; "https omitted")]
    #[test_case("http://bam.example.com:80", "http://bam.example.com:80", 80 ; "http explicit")]
    #[test_case("https://bam.example.com:443", "https://bam.example.com:443", 443 ; "https explicit")]
    #[test_case("http://host.com:", "http://host.com:50055", 50055 ; "http empty")]
    #[test_case("https://host.com:", "https://host.com:50056", 50056 ; "https empty")]
    fn test_extract_bam_url_default_port(input: &str, expected: &str, expected_port: u16) {
        let matches = create_test_matches(Some(input));
        let url = parse_bam_url(matches.value_of("bam_url")).unwrap().unwrap();
        assert_eq!(url, expected);
        assert_eq!(
            Url::parse(&url).unwrap().port_or_known_default(),
            Some(expected_port)
        );
    }

    // Empty or missing inputs disable BAM
    #[test_case(Some("") ; "empty")]
    #[test_case(Some("   ") ; "spaces")]
    #[test_case(Some("\t\n ") ; "whitespace")]
    #[test_case(None ; "missing argument")]
    fn test_extract_bam_url_empty_inputs(input: Option<&str>) {
        let matches = create_test_matches(input);
        assert_eq!(parse_bam_url(matches.value_of("bam_url")).unwrap(), None);
    }

    // Unsupported schemes
    #[test_case("ftp://invalid.com", "ftp")]
    #[test_case("HTTP://bam.example.com", "HTTP")]
    fn test_extract_bam_url_unsupported_scheme(input: &str, scheme: &str) {
        let matches = create_test_matches(Some(input));
        assert_eq!(
            parse_bam_url(matches.value_of("bam_url")),
            Err(BamUrlError::UnsupportedScheme {
                scheme: scheme.to_owned()
            })
        );
    }

    // Invalid formats
    #[test_case("://invalid", ParseError::RelativeUrlWithoutBase)]
    #[test_case("http://", ParseError::EmptyHost)]
    // Invalid ports
    #[test_case("host.com:abc", ParseError::InvalidPort)]
    #[test_case("host.com:99999", ParseError::InvalidPort)]
    #[test_case("http://host.com:0", ParseError::InvalidPort)]
    // Invalid IPv6 addresses
    #[test_case("[::1", ParseError::InvalidIpv6Address)]
    // Invalid IPv6 ports
    #[test_case("[fe80::1]:abc", ParseError::InvalidPort)]
    fn test_extract_bam_url_invalid_format(input: &str, source: ParseError) {
        let matches = create_test_matches(Some(input));
        assert_eq!(
            parse_bam_url(matches.value_of("bam_url")),
            Err(BamUrlError::InvalidUrlFormat {
                url: input.to_owned(),
                source
            })
        );
    }

    #[test]
    fn test_normalize_bam_url_trims_whitespace() {
        assert_eq!(
            normalize_bam_url(" http://localhost:50055 "),
            Ok("http://localhost:50055".to_string())
        );
    }

    #[test]
    fn test_normalize_bam_url_rejects_a_url_tonic_cannot_dial() {
        assert!(matches!(
            normalize_bam_url("http://bäm.example:8080"),
            Err(BamUrlError::InvalidEndpoint { .. })
        ));
    }
}
