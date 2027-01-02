mod config;
mod daemon;
mod db;
mod fs;
mod import;

use anyhow::{bail, Result};
use config::Config;
use daemon::RpcRequest;
use std::path::PathBuf;

const USAGE: &str = "\
OceanFS: A forkable FUSE file system backed by OceanSeek (Single-DB DML CoW + Tiered LOB)

Usage: oceanfs <COMMAND> [ARGS]

Commands:
  import <SOURCE> <BRANCH>       Import a local directory into a new OceanFS branch
  mount <BRANCH> <MOUNTPOINT>    Mount an existing OceanFS branch at a local directory
  fork <SOURCE> <TARGET>         Fork an existing branch into a new branch via O(1) DML CoW
  list                           List all branches and their mount status
  unmount <TARGET>               Unmount a mounted branch (by mountpoint path or branch name)
  drop <BRANCH>                  Drop an OceanFS branch and reclaim unshared storage";

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() || matches!(args[0].as_str(), "-h" | "--help" | "help") {
        println!("{}", USAGE);
        return Ok(());
    }
    if matches!(args[0].as_str(), "-V" | "--version") {
        println!("oceanfs {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }

    let cfg = Config::from_env()?;
    let cmd = args[0].as_str();

    match cmd {
        "_daemon" => {
            daemon::run_daemon(&cfg)?;
        }
        "stop-daemon" => {
            let sock = cfg.daemon_sock_path();
            if sock.exists() {
                if let Err(err) = daemon::try_send_rpc(&sock, &RpcRequest::Shutdown) {
                    if err
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::ConnectionRefused)
                    {
                        let _ = std::fs::remove_file(&sock);
                    }
                }
            }
        }
        _ => {
            let req = match cmd {
                "import" => {
                    if args.len() != 3 {
                        bail!("usage: oceanfs import <source> <branch>");
                    }
                    let source = PathBuf::from(&args[1]);
                    let abs_src = std::fs::canonicalize(&source).unwrap_or(source);
                    RpcRequest::Import {
                        source: abs_src,
                        branch: args[2].clone(),
                    }
                }
                "mount" => {
                    if args.len() != 3 {
                        bail!("usage: oceanfs mount <branch> <mountpoint>");
                    }
                    let mountpoint = PathBuf::from(&args[2]);
                    let abs_mp = if mountpoint.is_absolute() {
                        mountpoint
                    } else {
                        std::env::current_dir()?.join(mountpoint)
                    };
                    RpcRequest::Mount {
                        branch: args[1].clone(),
                        mountpoint: abs_mp,
                    }
                }
                "fork" => {
                    if args.len() != 3 {
                        bail!("usage: oceanfs fork <source> <target>");
                    }
                    RpcRequest::Fork {
                        source: args[1].clone(),
                        target: args[2].clone(),
                    }
                }
                "list" => {
                    if args.len() != 1 {
                        bail!("usage: oceanfs list");
                    }
                    RpcRequest::List
                }
                "unmount" => {
                    if args.len() != 2 {
                        bail!("usage: oceanfs unmount <mountpoint_or_branch>");
                    }
                    let target = args[1].clone();
                    let p = PathBuf::from(&target);
                    let resolved_path = if p.is_absolute() {
                        Some(p)
                    } else {
                        std::env::current_dir().ok().map(|cwd| cwd.join(p))
                    };
                    RpcRequest::Unmount {
                        target,
                        resolved_path,
                    }
                }
                "drop" => {
                    if args.len() != 2 {
                        bail!("usage: oceanfs drop <branch>");
                    }
                    RpcRequest::Drop {
                        branch: args[1].clone(),
                    }
                }
                other => bail!("unknown command '{}'\n\n{}", other, USAGE),
            };

            let resp = daemon::send_rpc(&cfg, &req)?;
            if !resp.ok {
                bail!("{}", resp.output);
            }
            if !resp.output.is_empty() {
                println!("{}", resp.output);
            }
        }
    }

    Ok(())
}
