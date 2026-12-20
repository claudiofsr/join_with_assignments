use super::*;

#[test]
/// A linha de soma da base de cálculo dos créditos é líquida da parcela vinculada à receita cumulativa;
/// as linhas de origem mantêm o valor declarado, e `Total` = `Valor` líquido + parcela cumulativa.
fn soma_da_base_de_calculo_e_liquida_da_parcela_cumulativa() -> JoinResult<()> {
    let cst = coluna(Left, "cst");
    let nat = coluna(Left, "natureza");
    let [
        valor_bc,
        trib,
        ntrib,
        export,
        nao_cumulativa,
        cumulativa,
        total,
    ] = COLUNAS_DE_VALOR;

    // Base fictícia: CST 53 (rateado: 900 não cumulativa + 100 cumulativa) e CST 50 (apropriação direta).
    let entrada = df![
        "CNPJ Base" => ["29.456.789"; 2],
        "Ano do Período de Apuração" => [2024i64; 2],
        "Trimestre do Período de Apuração" => [1i64; 2],
        "Mês do Período de Apuração" => [1i64; 2],
        "Tipo de Operação" => [1i64; 2],
        "Tipo de Crédito" => [1i64; 2],
        cst => [53i64, 50],
        "Alíquota de PIS/PASEP (em percentual)" => [1.65; 2],
        "Alíquota de COFINS (em percentual)" => [7.6; 2],
        nat => [1i64; 2],
        valor_bc => [1000.0, 500.0],
        trib => [Some(600.0), Some(500.0)],
        ntrib => [Some(300.0), None],
        export => [None::<f64>, None],
        nao_cumulativa => [900.0, 500.0],
        cumulativa => [Some(100.0), None],
        total => [1000.0, 500.0],
    ]?;

    let resultado: DataFrame =
        adicionar_linhas_de_soma_da_bc_dos_creditos(entrada.lazy(), argumentos_de_uniao())?
            .collect()?;

    let soma = resultado
        .clone()
        .lazy()
        .filter(col(cst).eq(lit(200i64)))
        .collect()?;
    assert_eq!(soma.height(), 1);

    let obtido = |df: &DataFrame, nome: &str| -> PolarsResult<Option<f64>> {
        Ok(df.column(nome)?.f64()?.get(0))
    };
    assert_eq!(obtido(&soma, valor_bc)?, Some(1400.0)); // líquida: 900 + 500
    assert_eq!(obtido(&soma, nao_cumulativa)?, Some(1400.0));
    assert_eq!(obtido(&soma, cumulativa)?, Some(100.0)); // valores excluídos
    assert_eq!(obtido(&soma, total)?, Some(1500.0)); // base declarada: 1.400 + 100

    let origem = resultado.lazy().filter(col(cst).eq(lit(53i64))).collect()?;
    assert_eq!(obtido(&origem, valor_bc)?, Some(1000.0)); // linha de origem: valor declarado

    Ok(())
}
