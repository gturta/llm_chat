use thiserror::Error;

#[derive(Error, Debug)]
pub enum AppError {
    #[error("Reqwest error")]
    Reqwest(#[from] reqwest::Error),
    #[error("IO error")]
    Io(#[from] std::io::Error),
    #[error("Utf8 error")]
    Utf8(#[from] std::str::Utf8Error)
}
