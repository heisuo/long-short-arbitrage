use market_engine::{
    Fixed18,
    domain::{
        Side,
        cross_symbol::{
            BatchQuote, PriceDepthInput, PriceDepthRule, current_price_depth,
        },
    },
};

fn fixed(value: &str) -> Fixed18 {
    Fixed18::parse(value).expect("test decimal is valid")
}

fn batch(id: u64, quantity: &str, price: &str) -> BatchQuote {
    BatchQuote {
        id,
        remaining_quantity: fixed(quantity),
        average_price: fixed(price),
    }
}

fn rules(gaps: &[&str]) -> Vec<PriceDepthRule> {
    gaps.iter()
        .enumerate()
        .map(|(index, gap)| PriceDepthRule {
            layer_no: u8::try_from(index + 1).expect("layer fits"),
            gap_rate: fixed(gap),
        })
        .collect()
}

#[test]
fn price_depth_counts_short_base_and_crossed_unfilled_boundaries() {
    let batches = vec![batch(1, "1", "100")];
    let rules = rules(&["2", "2", "2"]);

    assert_eq!(
        current_price_depth(&PriceDepthInput {
            side: Side::Short,
            close_price: fixed("106.2"),
            batches: &batches,
            last_fill_price: Some(fixed("100")),
            next_layer: 1,
            rules: &rules,
            max_layers: 3,
        })
        .expect("depth is valid"),
        4
    );
}

#[test]
fn price_depth_mirrors_unfilled_boundaries_for_long_side() {
    let batches = vec![batch(1, "1", "100")];
    let rules = rules(&["2", "2", "2"]);

    assert_eq!(
        current_price_depth(&PriceDepthInput {
            side: Side::Long,
            close_price: fixed("93.8"),
            batches: &batches,
            last_fill_price: Some(fixed("100")),
            next_layer: 1,
            rules: &rules,
            max_layers: 3,
        })
        .expect("depth is valid"),
        4
    );
}

#[test]
fn price_depth_rebound_counts_only_currently_losing_real_batches() {
    let batches = vec![
        batch(1, "1", "100"),
        batch(2, "1", "98"),
        batch(3, "1", "96"),
    ];
    let rules = rules(&["2", "2", "2", "2"]);

    assert_eq!(
        current_price_depth(&PriceDepthInput {
            side: Side::Long,
            close_price: fixed("99"),
            batches: &batches,
            last_fill_price: Some(fixed("96")),
            next_layer: 3,
            rules: &rules,
            max_layers: 4,
        })
        .expect("depth is valid"),
        1
    );
}

#[test]
fn price_depth_adds_virtual_boundaries_after_real_losing_batches() {
    let batches = vec![batch(1, "1", "100"), batch(2, "1", "102")];
    let rules = rules(&["2", "2", "2"]);

    assert_eq!(
        current_price_depth(&PriceDepthInput {
            side: Side::Short,
            close_price: fixed("106.2"),
            batches: &batches,
            last_fill_price: Some(fixed("102")),
            next_layer: 2,
            rules: &rules,
            max_layers: 3,
        })
        .expect("depth is valid"),
        4
    );
}

#[test]
fn price_depth_stops_at_missing_rule_and_caps_at_thirty_one() {
    let batches = vec![batch(1, "1", "100")];
    let one_rule = rules(&["2"]);
    assert_eq!(
        current_price_depth(&PriceDepthInput {
            side: Side::Short,
            close_price: fixed("110"),
            batches: &batches,
            last_fill_price: Some(fixed("100")),
            next_layer: 1,
            rules: &one_rule,
            max_layers: 3,
        })
        .expect("depth is valid"),
        2
    );

    let thirty_rules = rules(&["1"; 30]);
    assert_eq!(
        current_price_depth(&PriceDepthInput {
            side: Side::Short,
            close_price: fixed("200"),
            batches: &batches,
            last_fill_price: Some(fixed("100")),
            next_layer: 1,
            rules: &thirty_rules,
            max_layers: 30,
        })
        .expect("depth is valid"),
        31
    );
}
