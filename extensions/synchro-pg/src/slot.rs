// PG16 exposes conflict status for logical slots. WAL loss is checked separately.
#[cfg(feature = "pg16")]
macro_rules! invalidation_reason {
    ($slot:literal) => {
        concat!(
            "(CASE WHEN ",
            $slot,
            ".conflicting IS NOT FALSE THEN 'conflict'::text END)"
        )
    };
}

#[cfg(not(feature = "pg16"))]
macro_rules! invalidation_reason {
    ($slot:literal) => {
        concat!($slot, ".invalidation_reason")
    };
}

pub(crate) use invalidation_reason;
