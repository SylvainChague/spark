use anyhow::{Context, Result};

const USAGE: &str = "Usage:
  spark-ooc index --rad <file.rad> --coords <frame> [--out <file.radindex>] [--skip-full-sha256] [--force]
  spark-ooc --out-of-core <input.ply> --coords <frame> --output <file.rad> --job-dir <folder>
    [--memory-gib=64] [--workers=8] [--bucket-splats=2000000] [--max-sh=0|1]
  spark-ooc --resume --job-dir <folder> [--memory-gib=64] [--workers=8]
  spark-ooc --cleanup --job-dir <folder>
  spark-ooc --validate-rad <file.rad>
Frames: ldb, rdb, lub, rub, ldf, rdf, luf, ruf";

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() == 1 && (args[0] == "--help" || args[0] == "-h") {
        println!("{USAGE}");
        return Ok(());
    }
    spark_ooc::dispatch(args).context(USAGE)?
}
