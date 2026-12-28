#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApiScope {
    Read,
    Write,
    Admin,
    /// Constrained child-key management; never implies admin or data access.
    Mint,
    View(String),
}

impl ApiScope {
    pub fn parse_view(scope: &str) -> Option<Self> {
        let (ns, view) = scope.strip_prefix("view:")?.split_once('/')?;
        let valid = |part: &str| {
            !matches!(part, "" | "." | "..")
                && part
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
        };
        (valid(ns) && valid(view)).then(|| Self::View(scope.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        match self {
            ApiScope::Read => "read",
            ApiScope::Write => "write",
            ApiScope::Admin => "admin",
            ApiScope::Mint => "mint",
            ApiScope::View(scope) => scope,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InboundKey {
    pub name: String,
    pub token: String,
    pub scopes: Vec<ApiScope>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InboundAuth {
    Open,
    DeriveFromRequest,
    Keys(Vec<InboundKey>),
}

impl InboundAuth {
    pub fn open() -> Self {
        Self::Open
    }

    pub fn derived_admin_key(token: String) -> Self {
        Self::Keys(vec![InboundKey {
            name: "deriveFromStore".to_string(),
            token,
            scopes: vec![ApiScope::Admin, ApiScope::Read, ApiScope::Write],
        }])
    }

    pub fn derive_from_request() -> Self {
        Self::DeriveFromRequest
    }

    pub fn is_open(&self) -> bool {
        matches!(self, Self::Open)
    }
}
