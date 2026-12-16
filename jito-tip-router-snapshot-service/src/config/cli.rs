use {
    super::TipRouterSnapshotConfig,
    clap::{Arg, ArgMatches},
    solana_clap_utils::{input_parsers::pubkey_of, input_validators::is_pubkey},
    std::path::PathBuf,
};

const ENABLE_ARG: &str = "enable_tip_router_snapshot_service";
const OUTPUT_DIR_ARG: &str = "tip_router_snapshot_output_dir";
const TIP_DISTRIBUTION_PROGRAM_ID_ARG: &str = "tip_router_snapshot_tip_distribution_program_id";
const PRIORITY_FEE_DISTRIBUTION_PROGRAM_ID_ARG: &str =
    "tip_router_snapshot_priority_fee_distribution_program_id";
const TIP_PAYMENT_PROGRAM_ID_ARG: &str = "tip_router_snapshot_tip_payment_program_id";

pub fn args<'a, 'b>() -> Vec<Arg<'a, 'b>> {
    vec![
        Arg::with_name(ENABLE_ARG)
            .long("enable-tip-router-snapshot-service")
            .takes_value(false)
            .requires_all(&[
                "no_voting",
                OUTPUT_DIR_ARG,
                TIP_DISTRIBUTION_PROGRAM_ID_ARG,
                PRIORITY_FEE_DISTRIBUTION_PROGRAM_ID_ARG,
                TIP_PAYMENT_PROGRAM_ID_ARG,
            ])
            .help("Enable the Jito tip-router snapshot service; requires --no-voting"),
        Arg::with_name(OUTPUT_DIR_ARG)
            .long("tip-router-snapshot-output-dir")
            .value_name("PATH")
            .takes_value(true)
            .requires(ENABLE_ARG)
            .help("Directory for tip-router snapshot artifacts"),
        Arg::with_name(TIP_DISTRIBUTION_PROGRAM_ID_ARG)
            .long("tip-router-snapshot-tip-distribution-program-id")
            .value_name("PUBKEY")
            .takes_value(true)
            .validator(is_pubkey)
            .requires(ENABLE_ARG)
            .help("Tip-distribution program id"),
        Arg::with_name(PRIORITY_FEE_DISTRIBUTION_PROGRAM_ID_ARG)
            .long("tip-router-snapshot-priority-fee-distribution-program-id")
            .value_name("PUBKEY")
            .takes_value(true)
            .validator(is_pubkey)
            .requires(ENABLE_ARG)
            .help("Priority-fee distribution program id"),
        Arg::with_name(TIP_PAYMENT_PROGRAM_ID_ARG)
            .long("tip-router-snapshot-tip-payment-program-id")
            .value_name("PUBKEY")
            .takes_value(true)
            .validator(is_pubkey)
            .requires(ENABLE_ARG)
            .help("Tip-payment program id"),
    ]
}

/// Every value is present and valid: clap enforces the enable flag's requirements and validators.
pub fn config_from_matches(matches: &ArgMatches) -> Option<TipRouterSnapshotConfig> {
    let pubkey = |name| pubkey_of(matches, name).unwrap();
    matches
        .is_present(ENABLE_ARG)
        .then(|| TipRouterSnapshotConfig {
            output_dir: PathBuf::from(matches.value_of(OUTPUT_DIR_ARG).unwrap()),
            tip_distribution_program_id: pubkey(TIP_DISTRIBUTION_PROGRAM_ID_ARG),
            priority_fee_distribution_program_id: pubkey(PRIORITY_FEE_DISTRIBUTION_PROGRAM_ID_ARG),
            tip_payment_program_id: pubkey(TIP_PAYMENT_PROGRAM_ID_ARG),
        })
}

#[cfg(test)]
mod tests {
    use {super::*, clap::App, solana_pubkey::Pubkey};

    fn parse(args: &[String]) -> clap::Result<Option<TipRouterSnapshotConfig>> {
        App::new("validator")
            .arg(Arg::with_name("no_voting").long("no-voting"))
            .args(&super::args())
            .get_matches_from_safe(
                std::iter::once("validator").chain(args.iter().map(String::as_str)),
            )
            .map(|matches| config_from_matches(&matches))
    }

    #[test]
    fn enable_requires_no_voting_output_dir_and_program_ids() {
        let ids = [1, 2, 3].map(|n| Pubkey::from([n; 32]));
        let args = [
            "--enable-tip-router-snapshot-service".to_string(),
            "--no-voting".to_string(),
            "--tip-router-snapshot-output-dir=out".to_string(),
            format!(
                "--tip-router-snapshot-tip-distribution-program-id={}",
                ids[0]
            ),
            format!(
                "--tip-router-snapshot-priority-fee-distribution-program-id={}",
                ids[1]
            ),
            format!("--tip-router-snapshot-tip-payment-program-id={}", ids[2]),
        ];

        assert_eq!(parse(&[]).unwrap(), None);
        assert_eq!(
            parse(&args).unwrap(),
            Some(TipRouterSnapshotConfig {
                output_dir: PathBuf::from("out"),
                tip_distribution_program_id: ids[0],
                priority_fee_distribution_program_id: ids[1],
                tip_payment_program_id: ids[2],
            })
        );
        for missing in 1..args.len() {
            let mut partial = args.to_vec();
            partial.remove(missing);
            assert_eq!(
                parse(&partial).unwrap_err().kind,
                clap::ErrorKind::MissingRequiredArgument,
                "without {}",
                args[missing]
            );
        }
    }
}
