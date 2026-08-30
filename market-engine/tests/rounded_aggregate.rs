use market_engine::{
    Fixed18,
    domain::ledger::{VirtualBatch, plan_rounded_aggregate_exit},
};

fn fixed(value: &str) -> Fixed18 {
    Fixed18::parse(value).expect("test decimal is valid")
}

fn batch(id: u64, sequence_no: u32, original: &str, remaining: &str) -> VirtualBatch {
    VirtualBatch {
        id,
        sequence_no,
        original_quantity: fixed(original),
        remaining_quantity: fixed(remaining),
        average_price: fixed("100"),
    }
}

#[test]
fn rounded_aggregate_uses_frozen_full_reference_and_cascades_real_allocations() {
    let plan = plan_rounded_aggregate_exit(
        &[
            batch(1, 1, "8", "1"),
            batch(2, 2, "2", "2"),
            batch(3, 3, "3", "3"),
        ],
        1,
        1,
        fixed("8"),
        fixed("1"),
    )
    .expect("rounded plan is valid");

    assert_eq!(plan.selection_share, fixed("0.5"));
    assert_eq!(plan.raw_base_quantity, fixed("4"));
    assert_eq!(plan.planned_base_quantity, fixed("4"));
    assert_eq!(plan.actual_base_quantity, fixed("3"));
    assert_eq!(plan.virtual_quantity, fixed("7"));
    assert_eq!(plan.actual_quantity, fixed("6"));
    assert_eq!(plan.allocations.len(), 2);
    assert_eq!(plan.allocations[0].batch_id, 1);
    assert_eq!(plan.allocations[0].quantity, fixed("1"));
    assert_eq!(plan.allocations[1].batch_id, 2);
    assert_eq!(plan.allocations[1].quantity, fixed("2"));
}

#[test]
fn rounded_aggregate_half_up_and_minimum_one_use_target_depth() {
    let batches = [batch(1, 1, "5", "5"), batch(2, 2, "3", "3")];
    let midpoint = plan_rounded_aggregate_exit(&batches, 1, 1, fixed("5"), fixed("1"))
        .expect("midpoint plan is valid");
    let minimum = plan_rounded_aggregate_exit(&batches, 31, 1, fixed("5"), fixed("1"))
        .expect("minimum plan is valid");

    assert_eq!(midpoint.raw_base_quantity, fixed("2.5"));
    assert_eq!(midpoint.planned_base_quantity, fixed("3"));
    assert_eq!(minimum.planned_base_quantity, fixed("1"));
}

#[test]
fn rounded_aggregate_rounds_repeating_virtual_price_to_fixed18_half_even() {
    let plan = plan_rounded_aggregate_exit(
        &[
            VirtualBatch {
                id: 46,
                sequence_no: 20,
                original_quantity: fixed("19"),
                remaining_quantity: fixed("7"),
                average_price: fixed("156.33"),
            },
            VirtualBatch {
                id: 118,
                sequence_no: 42,
                original_quantity: fixed("26"),
                remaining_quantity: fixed("26"),
                average_price: fixed("111.33"),
            },
        ],
        11,
        46,
        fixed("19"),
        fixed("1"),
    )
    .expect("a repeating weighted average must remain representable on the wire");

    assert_eq!(plan.planned_base_quantity, fixed("1"));
    assert_eq!(plan.virtual_average_price, fixed("112.996666666666666667"));
}
