use super::*;

/// Regressão (M2): na auditoria, a devolução de vendas (natureza 12) vincula-se
/// exclusivamente à receita tributada no mercado interno — CST 50 e código 101
/// (art. 3º, VIII, das Leis nº 10.637/2002 e nº 10.833/2003; art. 192 da IN RFB nº 2.121/2022).
/// A aba original preserva o declarado; a revenda rateada (CST 53) passa ao CST 50.
#[test]
fn devolucao_vira_cst_50_e_codigo_101_somente_na_auditoria() -> JoinResult<()> {
    let cst = coluna(Left, "cst");
    let cod = coluna(Left, "cod_cred");
    let entrada = df![
        coluna(Left, "tipo_operacao") => [1i64, 1, 1, 1, 2],
        coluna(Left, "tipo_cred") => [Some(1i64); 5],
        cst => [56i64, 50, 53, 56, 1],
        cod => [Some(106i64), Some(101), Some(103), None, None],
        coluna(Left, "natureza") => [Some(12i64), Some(12), Some(1), Some(12), None],
        coluna(Left, "registro") => ["C170"; 5],
        coluna(Left, "cfop") => [1202i64, 1202, 1102, 1202, 5102],
        coluna(Left, "ncm") => [Some("2202.10.00"); 5],
        coluna(Left, "aliq_pis") => [1.65; 5],
        coluna(Left, "aliq_cof") => [7.6; 5],
        coluna(Left, "valor_bc") => [1000.0, 500.0, 2000.0, 300.0, 100.0],
        coluna(Left, "valor_item") => [1000.0, 500.0, 2000.0, 300.0, 100.0],
        coluna(Left, "contribuinte_cnpj") => ["11.222.333/0001-81"; 5],
        "Ano do Período de Apuração" => [2024i64; 5],
        "Trimestre do Período de Apuração" => [1i64; 5],
        "Mês do Período de Apuração" => [1i64; 5],
        coluna(Left, "item_desc") => [Some("BENS PARA REVENDA"); 5],
        coluna(Left, "contabil") => [Some("CUSTO"); 5],
        coluna(Left, "informacao") => [None::<&str>; 5],
    ]?;

    let original = selecionar_colunas_apos_filtros(entrada.clone().lazy(), false)?.collect()?;
    let auditado = selecionar_colunas_apos_filtros(entrada.lazy(), true)?.collect()?;

    let valores = |df: &DataFrame, nome: &str| -> PolarsResult<Vec<Option<i64>>> {
        Ok(df.column(nome)?.i64()?.iter().collect())
    };

    // Original: CST e código declarados são preservados (mandamento 02).
    assert_eq!(
        valores(&original, cst)?,
        vec![Some(56), Some(50), Some(53), Some(56), Some(1)]
    );
    assert_eq!(
        valores(&original, cod)?,
        vec![Some(106), Some(101), Some(103), None, None]
    );

    // Auditoria: natureza 12 -> CST 50 e código 101; natureza 01 (CST 53) -> CST 50.
    // A saída tributada do mesmo NCM autoriza a reclassificação da revenda.
    assert_eq!(
        valores(&auditado, cst)?,
        vec![Some(50), Some(50), Some(50), Some(50), Some(1)]
    );
    assert_eq!(
        valores(&auditado, cod)?,
        vec![Some(101), Some(101), Some(103), None, None]
    );
    Ok(())
}
