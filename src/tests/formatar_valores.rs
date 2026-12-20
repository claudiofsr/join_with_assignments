use super::*;
use crate::configure_the_environment;

#[test]
/// Tests the formatting, rounding, and negligible value filtering of `formatar_valores`.
fn test_formatar_valores_comportamento() -> JoinResult<()> {
    // Configure standard terminal output for debug printing if tests fail
    configure_the_environment();

    let aliq_pis = coluna(Left, "aliq_pis");
    let aliq_cof = coluna(Left, "aliq_cof");
    let valor_bc = coluna(Left, "valor_bc");

    // Construct a mock DataFrame containing all required columns.
    // We include positive, negative, null, exactly on-threshold, and below-threshold values.
    let df_input = df![
        aliq_pis => [
            Some(1.65348), // Should round to 1.6535 (kept)
            Some(0.0001),  // Exactly on threshold (kept)
            Some(0.00003), // Rounds to 0.0000 (should become NULL)
            None,          // Existing NULL (should remain NULL)
            Some(0.0)      // Exactly zero (should become NULL)
        ],
        aliq_cof => [
            Some(7.60),     // Standard rate (kept)
            Some(0.0001),   // Exactly on threshold (kept)
            Some(-0.00003), // Rounds to -0.0000 (should become NULL)
            Some(0.0002),   // Above threshold (kept)
            None            // Existing NULL (should remain NULL)
        ],
        valor_bc => [
            Some(150.53216), // Should round to 150.5322 (kept)
            Some(-0.0001),   // Absolute value is on threshold (kept)
            Some(0.0),       // Exactly zero (should become NULL)
            Some(0.00005),   // Rounds to 0.0001 (should be kept due to rounding up)
            None             // Existing NULL (should remain NULL)
        ],
        "RBNC_Tributada" => [Some(10.0), None, None, None, None],
        "RBNC_NTributada" => [Some(20.0), None, None, None, None],
        "RBNC_Exportação" => [Some(30.0), None, None, None, None],
        "RecBrutaNCumulativa" => [Some(40.0), None, None, None, None],
        "RecBrutaCumulativa" => [Some(50.0), None, None, None, None],
        "ReceitaBrutaTotal" => [Some(60.0), None, None, None, None],
    ]?;

    println!("df_input: {df_input}");

    // Process through the optimized formatar_valores function
    let lazyframe = df_input.lazy();
    let result_df = formatar_valores(lazyframe).collect()?;

    // Construct the expected outcome
    let df_expected = df![
        aliq_pis => [
            Some(1.6535), // Rounded up
            Some(0.0001), // Kept
            None,         // Discarded (under threshold)
            None,         // Kept as NULL
            None          // Discarded (under threshold)
        ],
        aliq_cof => [
            Some(7.60),   // Kept
            Some(0.0001), // Kept
            None,         // Discarded (under threshold)
            Some(0.0002), // Kept
            None          // Kept as NULL
        ],
        valor_bc => [
            Some(150.5322), // Rounded up
            Some(-0.0001),  // Kept (absolute value >= threshold)
            None,           // Discarded (under threshold)
            Some(0.0001),   // Kept (rounded up to 0.0001, which is >= threshold)
            None            // Kept as NULL
        ],
        "RBNC_Tributada" => [Some(10.0), None, None, None, None],
        "RBNC_NTributada" => [Some(20.0), None, None, None, None],
        "RBNC_Exportação" => [Some(30.0), None, None, None, None],
        "RecBrutaNCumulativa" => [Some(40.0), None, None, None, None],
        "RecBrutaCumulativa" => [Some(50.0), None, None, None, None],
        "ReceitaBrutaTotal" => [Some(60.0), None, None, None, None],
    ]?;

    println!("result_df: {result_df}");

    // Assert that both the schema types and values match exactly
    assert_eq!(result_df, df_expected);

    Ok(())
}
