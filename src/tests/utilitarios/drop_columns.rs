use super::*;

// cargo test -- --help
// cargo test -- --show-output
// cargo test -- --show-output multiple_values

#[test]
/// `cargo test -- --show-output test_drop_columns`
fn test_drop_columns() -> PolarsResult<()> {
    let lf = df![
        "col_a" => &[1, 2, 3],
        "col_b" => &["a", "b", "c"],
        "col_c_temp" => &[true, false, true],
        "col_d" => &[10.0, 20.0, 30.0],
        "col_e_temp" => &[4, 5, 6],
    ]?
    .lazy();

    let columns_to_remove = &["col_c_temp", "non_existent", "col_e_temp"];

    let lf = lf.drop_columns(columns_to_remove)?;
    let df = lf.collect()?;

    let col_names: Vec<&str> = df.get_column_names().iter().map(|c| c.as_str()).collect();

    // Só as colunas temporárias existentes são removidas.
    assert!(!col_names.contains(&"col_c_temp"));
    assert!(!col_names.contains(&"col_e_temp"));

    // As demais colunas permanecem.
    assert!(col_names.contains(&"col_a"));
    assert!(col_names.contains(&"col_b"));
    assert!(col_names.contains(&"col_d"));

    // Número final de colunas.
    assert_eq!(df.width(), 3); // 5 initial - 2 removed = 3

    Ok(())
}
