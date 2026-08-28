//! Deterministic reverse routing from contracts to aggregate calculations.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{self, Display, Formatter},
};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum AggregateKind {
    SameSymbol,
    CrossSymbol,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct AggregateId {
    pub kind: AggregateKind,
    pub id: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AggregateDependency {
    pub id: AggregateId,
    pub contracts: Vec<String>,
}

impl AggregateDependency {
    pub fn new<I, S>(id: AggregateId, contracts: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            id,
            contracts: contracts.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DependencyError {
    InvalidAggregateId,
    InvalidContract,
    MissingContract,
    DuplicateAggregateId,
}

impl Display for DependencyError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidAggregateId => "aggregate identity must be positive",
            Self::InvalidContract => "aggregate contract is invalid",
            Self::MissingContract => "aggregate dependency must contain a contract",
            Self::DuplicateAggregateId => "aggregate identity is duplicated",
        })
    }
}

impl std::error::Error for DependencyError {}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DependencyIndex {
    by_contract: BTreeMap<String, Vec<AggregateId>>,
}

impl DependencyIndex {
    pub fn from_groups<I>(groups: I) -> Result<Self, DependencyError>
    where
        I: IntoIterator<Item = AggregateDependency>,
    {
        let mut by_contract: BTreeMap<String, Vec<AggregateId>> = BTreeMap::new();
        let mut ids = BTreeSet::new();
        for group in groups {
            if group.id.id == 0 {
                return Err(DependencyError::InvalidAggregateId);
            }
            if !ids.insert(group.id) {
                return Err(DependencyError::DuplicateAggregateId);
            }
            let contracts: BTreeSet<_> = group.contracts.into_iter().collect();
            if contracts.is_empty() {
                return Err(DependencyError::MissingContract);
            }
            for contract in contracts {
                if !valid_contract(&contract) {
                    return Err(DependencyError::InvalidContract);
                }
                by_contract.entry(contract).or_default().push(group.id);
            }
        }
        for ids in by_contract.values_mut() {
            ids.sort_unstable();
        }
        Ok(Self { by_contract })
    }

    pub fn affected(&self, contract: &str) -> &[AggregateId] {
        self.by_contract
            .get(contract)
            .map(Vec::as_slice)
            .unwrap_or_default()
    }
}

fn valid_contract(value: &str) -> bool {
    let mut parts = value.split('_');
    let valid_part = |part: &str| {
        (2..=20).contains(&part.len())
            && part
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    };
    parts.next().is_some_and(valid_part)
        && parts.next().is_some_and(valid_part)
        && parts.next().is_none()
}
