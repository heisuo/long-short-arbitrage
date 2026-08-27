use market_engine::{Fixed18, Rounding};

#[test]
fn fixed18_round_trips_and_uses_wide_multiplication() {
    let a = Fixed18::parse("100000000000.000000000000000001").unwrap();
    let b = Fixed18::parse("0.100000000000000000").unwrap();

    assert_eq!(
        a.checked_mul(b).unwrap().to_string(),
        "10000000000.000000000000000000"
    );
}

#[test]
fn fixed18_rejects_excess_scale_and_overflow() {
    assert!(Fixed18::parse("1.0000000000000000001").is_err());
    assert!(Fixed18::parse("999999999999999999999999999999999999999").is_err());
}

#[test]
fn fixed18_checked_add_subtract_and_divide_return_canonical_decimals() {
    let one_and_a_half = Fixed18::parse("1.500000000000000000").unwrap();
    let half = Fixed18::parse("0.500000000000000000").unwrap();

    assert_eq!(
        one_and_a_half.checked_add(half).unwrap().to_string(),
        "2.000000000000000000"
    );
    assert_eq!(
        one_and_a_half.checked_sub(half).unwrap().to_string(),
        "1.000000000000000000"
    );
    assert_eq!(
        one_and_a_half.checked_div(half).unwrap().to_string(),
        "3.000000000000000000"
    );
    assert!(
        one_and_a_half
            .checked_div(Fixed18::parse("0").unwrap())
            .is_err()
    );
}

#[test]
fn fixed18_quantizes_with_explicit_rounding() {
    let step = Fixed18::parse("0.1").unwrap();
    let positive_tie = Fixed18::parse("1.25").unwrap();
    let negative_tie = Fixed18::parse("-1.25").unwrap();
    let odd_tie = Fixed18::parse("1.35").unwrap();

    assert_eq!(
        positive_tie
            .quantize(step, Rounding::Floor)
            .unwrap()
            .to_string(),
        "1.200000000000000000"
    );
    assert_eq!(
        positive_tie
            .quantize(step, Rounding::Ceil)
            .unwrap()
            .to_string(),
        "1.300000000000000000"
    );
    assert_eq!(
        positive_tie
            .quantize(step, Rounding::HalfEven)
            .unwrap()
            .to_string(),
        "1.200000000000000000"
    );
    assert_eq!(
        negative_tie
            .quantize(step, Rounding::Floor)
            .unwrap()
            .to_string(),
        "-1.300000000000000000"
    );
    assert_eq!(
        negative_tie
            .quantize(step, Rounding::Ceil)
            .unwrap()
            .to_string(),
        "-1.200000000000000000"
    );
    assert_eq!(
        negative_tie
            .quantize(step, Rounding::HalfEven)
            .unwrap()
            .to_string(),
        "-1.200000000000000000"
    );
    assert_eq!(
        odd_tie
            .quantize(step, Rounding::HalfEven)
            .unwrap()
            .to_string(),
        "1.400000000000000000"
    );
}

#[test]
fn fixed18_serde_uses_a_string_and_rejects_json_numbers() {
    let value = Fixed18::parse("42.5").unwrap();

    assert_eq!(
        serde_json::to_string(&value).unwrap(),
        "\"42.500000000000000000\""
    );
    assert_eq!(
        serde_json::from_str::<Fixed18>("\"42.500000000000000000\"")
            .unwrap()
            .to_string(),
        "42.500000000000000000"
    );
    assert!(serde_json::from_str::<Fixed18>("42.5").is_err());
}

#[test]
fn fixed18_serde_round_trips_the_minimum_value() {
    let minimum = Fixed18::parse("-170141183460469231731.687303715884105727")
        .unwrap()
        .checked_sub(Fixed18::parse("0.000000000000000001").unwrap())
        .unwrap();
    let encoded = serde_json::to_string(&minimum).unwrap();

    assert_eq!(encoded, "\"-170141183460469231731.687303715884105728\"");
    assert_eq!(serde_json::from_str::<Fixed18>(&encoded).unwrap(), minimum);
}
