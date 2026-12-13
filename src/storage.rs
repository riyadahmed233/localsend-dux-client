use anyhow::{Context, Result, ensure};
use localsend::crypto::cert::{fingerprint_from_cert_der, generate_self_signed};
use localsend::discovery::DeviceIdentity;
use rustix::fs::{self, AtFlags, Mode, OFlags};
use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

pub fn identity(dir: &Path) -> Result<(DeviceIdentity, String)> {
    match std::fs::DirBuilder::new().mode(0o700).create(dir) {
        Ok(()) => (),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
        Err(e) => return Err(e.into()),
    }
    let metadata = dir.symlink_metadata()?;
    ensure!(metadata.is_dir() && metadata.mode() & 0o077 == 0, "Identity directory must be private");
    let path = dir.join("identity.pem");
    match std::fs::OpenOptions::new().read(true).custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32 | rustix::fs::OFlags::NONBLOCK.bits() as i32).open(&path) {
        Ok(file) => {
            let metadata = file.metadata()?;
            ensure!(metadata.is_file() && metadata.mode() & 0o077 == 0, "Identity file must be private");
            let mut text = String::new();
            file.take(64 * 1024).read_to_string(&mut text)?;
            let blocks = pem::parse_many(text)?;
            let cert = blocks.iter().find(|block| block.tag() == "CERTIFICATE").context("Missing certificate")?;
            let key = blocks.iter().find(|block| block.tag().ends_with("PRIVATE KEY")).context("Missing private key")?;
            Ok((DeviceIdentity { cert_pem: pem::encode(cert), private_key_pem: pem::encode(key) }, fingerprint_from_cert_der(cert.contents())))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let cert = generate_self_signed()?;
            let mut file = tempfile::NamedTempFile::new_in(dir)?;
            write!(file, "{}{}", cert.certificate_pem, cert.private_key_pem)?;
            file.as_file().sync_all()?;
            file.persist_noclobber(path)?;
            File::open(dir)?.sync_all()?;
            Ok((DeviceIdentity { cert_pem: cert.certificate_pem, private_key_pem: cert.private_key_pem }, cert.fingerprint))
        }
        Err(e) => Err(e.into()),
    }
}

pub fn filename(name: &str) -> Result<&str> {
    ensure!(!matches!(name, "" | "." | "..") && !name.contains(['/', '\\']) && !name.chars().any(char::is_control), "Offer contains an invalid filename");
    Ok(name)
}

pub struct Downloads {
    dir: File,
    pub path: PathBuf,
}

impl Downloads {
    pub fn open(home: &Path, bytes: u64) -> Result<Self> {
        let path = home.join("Downloads");
        let root = fs::open(home, OFlags::DIRECTORY | OFlags::RDONLY | OFlags::CLOEXEC, Mode::empty())?;
        let flags = OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::RDONLY | OFlags::CLOEXEC;
        let dir = match fs::openat(&root, "Downloads", flags, Mode::empty()) {
            Err(rustix::io::Errno::NOENT) => {
                match fs::mkdirat(&root, "Downloads", Mode::RWXU) {
                    Ok(()) | Err(rustix::io::Errno::EXIST) => (),
                    Err(e) => return Err(e.into()),
                }
                fs::openat(&root, "Downloads", flags, Mode::empty())?
            }
            result => result?,
        };
        let stat = fs::fstatvfs(&dir)?;
        ensure!(bytes <= stat.f_bavail.saturating_mul(stat.f_frsize), "Not enough free space in Downloads");
        let downloads = Self { dir: dir.into(), path };
        // Check support before telling the sender to upload.
        downloads.stage()?;
        Ok(downloads)
    }

    pub fn stage(&self) -> Result<File> {
        Ok(fs::openat(&self.dir, ".", OFlags::TMPFILE | OFlags::RDWR | OFlags::CLOEXEC, Mode::RUSR | Mode::WUSR).context("Downloads must support anonymous temporary files (O_TMPFILE)")?.into())
    }

    pub fn fd_path(file: &File) -> PathBuf {
        format!("/proc/self/fd/{}", file.as_raw_fd()).into()
    }

    pub fn publish(&self, file: &File, name: &str) -> Result<PathBuf> {
        filename(name)?;
        let source = Self::fd_path(file);
        let name = Path::new(name);
        let stem = name.file_stem().and_then(|s| s.to_str()).context("Invalid filename")?;
        let extension = name.extension().and_then(|s| s.to_str()).unwrap_or("");
        let extension = &extension[..extension.floor_char_boundary(48)];
        let extension = if extension.is_empty() { String::new() } else { format!(".{extension}") };
        for index in 0..10_000 {
            let suffix = if index == 0 { String::new() } else { format!(" ({index})") };
            let stem = &stem[..stem.floor_char_boundary(255 - suffix.len() - extension.len())];
            let candidate = if index == 0 && name.as_os_str().len() <= 255 { name.to_string_lossy().into_owned() } else { format!("{stem}{suffix}{extension}") };
            match fs::linkat(fs::CWD, &source, &self.dir, &candidate, AtFlags::SYMLINK_FOLLOW) {
                Ok(()) => {
                    self.dir.sync_all()?;
                    return Ok(self.path.join(candidate));
                }
                Err(rustix::io::Errno::EXIST) => continue,
                Err(e) => return Err(e.into()),
            }
        }
        anyhow::bail!("Too many files with the same name")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publication_never_follows_or_replaces_a_symlink() {
        let home = tempfile::tempdir().unwrap();
        let downloads = Downloads::open(home.path(), 4).unwrap();
        let trap = downloads.path.join("report.txt");
        std::os::unix::fs::symlink(home.path().join("outside"), &trap).unwrap();
        let mut staged = downloads.stage().unwrap();
        staged.write_all(b"test").unwrap();
        assert!(downloads.publish(&staged, "../outside").is_err());
        let published = downloads.publish(&staged, "report.txt").unwrap();
        assert_eq!(published.file_name().unwrap(), "report (1).txt");
        assert_eq!(std::fs::read(published).unwrap(), b"test");
        assert!(trap.is_symlink());
        assert!(!home.path().join("outside").exists());
    }
}
