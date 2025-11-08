use clap::{crate_version, Arg, ArgAction, ArgMatches, Command};
use fuser::MountOption;
use log::LevelFilter;

use crate::dbrunner::Sqlite;


mod archetypefs;
mod schema;
mod dbrunner;

fn launch_fs(flags: ArgMatches) -> Result<(), (anyhow::Error, &'static str)> {
    let dbpath = flags
        .get_one::<String>("source")
        .unwrap()
        .to_string();

    let dbconn = rusqlite::Connection::open(dbpath)
        .map_err(|e| (e.into(), "opening sqlite DB"))?;

    let sqlite = Sqlite::launch(dbconn)
        .map_err(|e| (e.into(), "launching database runner"))?;

    let optmp = flags
        .get_one::<String>("target");

    if let Some(mp) = optmp {
        let fs = archetypefs::ArchetypeFS::new(sqlite)
            .map_err(|e| (e.into(), "loading filesystem"))?;
        fuser::mount2(fs, mp, &[MountOption::DefaultPermissions])
            .map_err(|e| (e.into(), "during mount runtime"))?;
    }
    Ok(())
}

fn main() {
    let flags = Command::new("archetypefs")
        .version(crate_version!())
        .author("Adam Schwab")
        .arg(
            Arg::new("target")
                .long("target")
                .short('t')
                .value_name("TARGET")
                .help("Target directory to mount archetypefs"),
        )
        .arg(
            Arg::new("source")
                .long("sourcedb")
                .short('s')
                .value_name("SOURCE")
                .help("Source sqlite filename"),
        )
        .arg(
            Arg::new("v")
                .short('v')
                .action(ArgAction::Count)
                .help("Sets the level of verbosity"),
        )
        .get_matches();


    let verbosity = flags.get_count("v");
    let log_level = match verbosity {
        0 => LevelFilter::Error,
        1 => LevelFilter::Warn,
        2 => LevelFilter::Info,
        3 => LevelFilter::Debug,
        _ => LevelFilter::Trace,
    };
    env_logger::builder()
        .format_timestamp_nanos()
        .filter_level(log_level)
        .init();

    if let Err((e, msg)) = launch_fs(flags) {
        eprintln!("Fatal error {}: {}", msg, e);
        std::process::exit(2);
    }
}
