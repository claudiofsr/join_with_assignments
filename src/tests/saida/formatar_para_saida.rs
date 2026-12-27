use super::*;

#[test]
fn descricao_do_cst_somente_na_aba_de_itens() -> PolarsResult<()> {
    let cst = coluna(Left, "cst");
    let df = df![cst => [50i64]]?;

    let itens = formatar_para_saida(&df, "df_itens_de_docs_fiscais_result")?;
    let consolidacao = formatar_para_saida(&df, "df_consolidacao_natureza_da_bcalc")?;

    assert_eq!(itens.column(cst)?.dtype(), &DataType::String);
    assert_eq!(consolidacao.column(cst)?.dtype(), &DataType::Int64);

    Ok(())
}
