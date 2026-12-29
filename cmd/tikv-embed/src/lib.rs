// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Pure-Rust embedded Classic TiKV lifecycle entry point (zero FFI / C ABI).

use std::{
    ffi::OsString,
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicU8, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use clap::{App, Arg, ArgMatches};
use crypto::fips;
use service::service_event::ServiceEvent;
use tikv::{config::TikvConfig, server::local, storage::config::EngineType};
use tikv_util::mpsc as tikv_mpsc;

pub use kvproto;
pub use protobuf;
pub use tikv::server::local as local_service;
pub use tikv_alloc;
pub use tikv_util::host_thread::set_host_panic_check;

const STATE_IDLE: u8 = 0;
const STATE_RUNNING: u8 = 1;
const STATE_EXITED: u8 = 2;

static STATE: AtomicU8 = AtomicU8::new(STATE_IDLE);

struct ExitGuard;

impl Drop for ExitGuard {
    fn drop(&mut self) {
        tikv_util::thread_group::mark_shutdown();
        local::set_ready(false);
        local::unregister();
        STATE.store(STATE_EXITED, Ordering::SeqCst);
    }
}

struct Runtime {
    service_event_tx: tikv_mpsc::Sender<ServiceEvent>,
    thread: Option<JoinHandle<()>>,
}

static RUNTIME: Mutex<Option<Runtime>> = Mutex::new(None);

fn app() -> App<'static, 'static> {
    App::new("TiKV (embedded pure-Rust)")
        .arg(Arg::with_name("config").long("config").short("C").takes_value(true))
        .arg(Arg::with_name("log-level").long("log-level").short("L").takes_value(true))
        .arg(Arg::with_name("log-file").long("log-file").short("f").takes_value(true))
        .arg(Arg::with_name("addr").long("addr").short("A").takes_value(true))
        .arg(Arg::with_name("advertise-addr").long("advertise-addr").takes_value(true))
        .arg(Arg::with_name("status-addr").long("status-addr").takes_value(true))
        .arg(Arg::with_name("advertise-status-addr").long("advertise-status-addr").takes_value(true))
        .arg(Arg::with_name("data-dir").long("data-dir").short("s").takes_value(true))
        .arg(Arg::with_name("capacity").long("capacity").takes_value(true))
        .arg(
            Arg::with_name("pd-endpoints")
                .long("pd-endpoints")
                .aliases(&["pd", "pd-endpoint"])
                .takes_value(true)
                .multiple(true)
                .use_delimiter(true)
                .require_delimiter(true)
                .value_delimiter(","),
        )
        .arg(
            Arg::with_name("labels")
                .long("labels")
                .alias("label")
                .takes_value(true)
                .multiple(true)
                .use_delimiter(true)
                .require_delimiter(true)
                .value_delimiter(","),
        )
        .arg(Arg::with_name("metrics-addr").long("metrics-addr").takes_value(true))
}

fn load_config(matches: &ArgMatches<'_>) -> Result<TikvConfig, String> {
    let mut config = match matches.value_of_os("config") {
        Some(path) => TikvConfig::from_file(Path::new(path), None)
            .map_err(|e| format!("invalid TiKV configuration file: {e}"))?,
        None => TikvConfig::default(),
    };
    server::setup::try_overwrite_config_with_cmd_args(&mut config, matches)?;
    config.logger_compatible_adjust();
    config.storage.block_cache.min_shard_size = Some(16 * 1024 * 1024);
    if config.storage.block_cache.num_shard_bits == 6 {
        config.storage.block_cache.num_shard_bits = 9;
    }
    config
        .storage
        .validate_engine_type()
        .map_err(|e| format!("invalid storage.engine configuration: {e}"))?;
    Ok(config)
}

pub fn start(argv: &[String]) -> Result<(), String> {
    let mut args: Vec<OsString> = Vec::with_capacity(argv.len() + 1);
    args.push("tikv-embed".into());
    for a in argv {
        args.push(a.into());
    }
    let matches = app()
        .get_matches_from_safe(args)
        .map_err(|e| format!("tikv-embed args: {e}"))?;
    let config = load_config(&matches)?;

    let mut rt_guard = RUNTIME
        .lock()
        .map_err(|_| "tikv-embed runtime mutex poisoned".to_owned())?;
    if STATE
        .compare_exchange(STATE_IDLE, STATE_RUNNING, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return Err("embedded TiKV already started".to_owned());
    }

    fips::maybe_enable();
    local::enable_embedded();
    tikv_util::sys::set_use_allocator_resident_memory(true);
    let (service_event_tx, service_event_rx) = tikv_mpsc::unbounded();
    let tx = service_event_tx.clone();
    let thread = std::thread::Builder::new()
        .name("tikv-embed-main".to_owned())
        .spawn(move || {
            let _exit_guard = ExitGuard;
            server::setup::initial_logger(&config);
            tikv::log_tikv_info(option_env!("TIKV_BUILD_TIME"));
            fips::log_status();
            config.memory.init();
            if !local::is_stop_requested() {
                match config.storage.engine {
                    EngineType::RaftKv => server::server::run_tikv(config, tx, service_event_rx),
                    EngineType::RaftKv2 => server::server2::run_tikv(config, tx, service_event_rx),
                }
            }
        })
        .map_err(|e| {
            STATE.store(STATE_EXITED, Ordering::SeqCst);
            format!("failed to spawn TiKV thread: {e}")
        })?;

    *rt_guard = Some(Runtime {
        service_event_tx,
        thread: Some(thread),
    });
    Ok(())
}

pub fn wait_ready(timeout: Duration) -> Result<u64, String> {
    let deadline = Instant::now().checked_add(timeout);
    loop {
        if local::is_ready() {
            return Ok(local::store_id());
        }
        if STATE.load(Ordering::SeqCst) == STATE_EXITED {
            return Err("embedded TiKV exited before becoming ready".to_owned());
        }
        if deadline.is_some_and(|d| Instant::now() >= d) {
            return Err("embedded TiKV wait_ready timed out".to_owned());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

pub fn store_id() -> u64 {
    local::store_id()
}

pub fn stop(graceful: bool, timeout: Duration) -> Result<(), String> {
    let deadline = Instant::now().checked_add(timeout);
    {
        let mut guard = RUNTIME
            .lock()
            .map_err(|_| "tikv-embed runtime mutex poisoned".to_owned())?;
        local::set_drain_timeout(timeout);
        if let Some(runtime) = guard.as_mut() {
            let event = if graceful {
                ServiceEvent::GracefulShutdown
            } else {
                ServiceEvent::Exit
            };
            let _ = runtime.service_event_tx.send(event);
        }
        local::request_stop();
        tikv_util::thread_group::mark_shutdown();
    }

    while STATE.load(Ordering::SeqCst) != STATE_EXITED {
        if deadline.is_some_and(|d| Instant::now() >= d) {
            return Err("embedded TiKV stop timed out".to_owned());
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let handle = RUNTIME
        .lock()
        .ok()
        .and_then(|mut g| g.as_mut().and_then(|r| r.thread.take()));
    if let Some(handle) = handle {
        let _ = handle.join();
    }
    Ok(())
}
