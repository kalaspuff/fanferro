//! Copies the guides of `docs/guides` into `OUT_DIR`, from where maturin puts them into the wheel
//! as `fanferro/guides/` (`[tool.maturin] include`), for `fanferro guide <name>`.

use std::path::{Path, PathBuf};
use std::{env, fs, io};

fn main() -> io::Result<()> {
    let guides = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/guides");
    println!("cargo::rerun-if-changed={}", guides.display());
    let copies = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo sets OUT_DIR")).join("guides");
    if copies.exists() {
        fs::remove_dir_all(&copies)?; // a guide that was renamed or deleted
    }
    fs::create_dir_all(&copies)?;
    for entry in fs::read_dir(&guides)? {
        let path = entry?.path();
        if let (Some("md"), Some(name)) = (path.extension().and_then(|extension| extension.to_str()), path.file_name())
        {
            fs::copy(&path, copies.join(name))?;
        }
    }
    Ok(())
}
