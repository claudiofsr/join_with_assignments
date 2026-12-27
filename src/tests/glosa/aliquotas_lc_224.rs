use super::*;

#[test]
fn aliquotas_reduzidas_a_10_por_cento_da_alíquota_padrao() -> PolarsResult<()> {
    let df = df![
        "pis" => [Some(0.165), Some(0.065), Some(0.0), Some(1.65), Some(0.165), None],
        "cof" => [Some(0.76), Some(0.30), Some(0.0), Some(7.6), Some(7.6), Some(0.76)],
    ]?;

    let resultado = df
        .lazy()
        .select([aliquotas_reduzidas_lc_224("pis", "cof").alias("r")])
        .collect()?;
    let valores: Vec<Option<bool>> = resultado.column("r")?.bool()?.iter().collect();

    assert_eq!(
        valores,
        vec![
            Some(true),  // não cumulativo reduzido
            Some(true),  // cumulativo reduzido
            Some(false), // alíquota zero
            Some(false), // alíquota padrão
            Some(false), // PIS reduzido, COFINS padrão
            Some(false), // PIS ausente
        ]
    );

    Ok(())
}
