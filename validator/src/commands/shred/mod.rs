use {
    crate::{
        admin_rpc_service,
        commands::{Result, jito_args},
    },
    clap::{App, ArgMatches, SubCommand, values_t_or_exit},
    std::path::Path,
};

pub fn shred_receiver_command<'a>() -> App<'a, 'a> {
    SubCommand::with_name("set-shred-receiver-address")
        .about("Set leader-broadcast shred receiver address(es)")
        .arg(jito_args::shred_receiver_address().required(true))
}

pub fn shred_retransmit_receiver_command<'a>() -> App<'a, 'a> {
    SubCommand::with_name("set-shred-retransmit-receiver-address")
        .about("Set TVU retransmit-stage shred receiver address(es)")
        .arg(jito_args::shred_retransmit_receiver_address().required(true))
}

pub fn execute(
    subcommand_matches: &ArgMatches,
    ledger_path: &Path,
    retransmit: bool,
) -> Result<()> {
    let arg = if retransmit {
        "shred_retransmit_receiver_address"
    } else {
        "shred_receiver_address"
    };
    let addr = values_t_or_exit!(subcommand_matches, arg, String).join(",");
    let admin_client = admin_rpc_service::connect(ledger_path);
    admin_rpc_service::runtime().block_on(async move {
        let admin_client = admin_client.await?;
        if retransmit {
            admin_client
                .set_shred_retransmit_receiver_address(addr)
                .await
        } else {
            admin_client.set_shred_receiver_address(addr).await
        }
    })?;
    Ok(())
}
