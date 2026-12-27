use super::*;

#[test]
fn preserva_cnpj_alfanumerico_e_normaliza_separadores() -> PolarsResult<()> {
    let df: DataFrame = df!(
        "chave" => &[
            Some("35260712abc345000190550010000000011000000019"),
            Some("12.34-56"),
            Some("ab12"),
            Some("abc123"),
            Some(""),
            None,
            Some("  "),
        ],
    )?;
    let cleaned = df.lazy().with_column(normalizar_chave("chave")).collect()?;
    let expected: DataFrame = df!(
        "chave" => &[
            Some("35260712ABC345000190550010000000011000000019"),
            Some("123456"),
            Some("AB12"),
            Some("ABC123"),
            Some(""),
            None,
            Some(""),
        ],
    )?;
    assert_eq!(cleaned, expected);
    Ok(())
}
