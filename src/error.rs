#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("MQTT: {0}")]
    Mqtt(String),

    #[error("mDNS: {0}")]
    Mdns(String),

    #[error("proxy id {proxy:?} is already claimed by a live proxy (retained Active is \"true\"); \
             if you are certain no other proxy runs with this id, clear it with --cleanup {proxy}")]
    ProxyIdClaimed { proxy: String },
}

pub type Result<T> = std::result::Result<T, Error>;
