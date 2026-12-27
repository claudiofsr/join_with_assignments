use super::*;

/// Avalia `expr` sobre `df` e devolve o resultado booleano linha a linha.
fn avaliar(df: DataFrame, expr: Expr) -> PolarsResult<Vec<Option<bool>>> {
    let resultado = df.lazy().select([expr.alias("resultado")]).collect()?;
    Ok(resultado.column("resultado")?.bool()?.iter().collect())
}

#[test]
/// Regressão (Situações 06a/06b): CST 49 e saídas NÃO são operações de crédito.
fn operacoes_de_credito_exclui_cst_49_saidas_e_cst_fora_do_intervalo() -> PolarsResult<()> {
    let tipo_operacao = coluna(Left, "tipo_operacao");
    let cst = coluna(Left, "cst");
    let natureza = coluna(Left, "natureza");

    let df = df![
        tipo_operacao => [2, 1, 1, 1, 1, 1, 3, 1],
        cst           => [49, 49, 50, 53, 66, 67, 50, 50],
        natureza      => [None, Some(1), Some(1), Some(1), Some(12), Some(1), Some(1), None],
    ]?;

    let resultado = avaliar(df, operacoes_de_credito()?)?;

    assert_eq!(
        resultado,
        vec![
            Some(false), // saída, CST 49 (caso reportado de glosa indevida)
            Some(false), // entrada, CST 49
            Some(true),  // entrada, CST 50
            Some(true),  // entrada, CST 53
            Some(true),  // entrada, CST 66, natureza 12
            Some(false), // CST 67
            Some(false), // ajuste (tipo 3)
            Some(false), // natureza nula
        ]
    );

    Ok(())
}

#[test]
fn csts_de_receita_bruta_e_de_credito_sao_disjuntos_para_cst_49() -> PolarsResult<()> {
    let cst = coluna(Left, "cst");
    let df = df![cst => [49, 1, 50, 56, 57, 60, 66, 67]]?;

    assert_eq!(
        avaliar(df.clone(), cst_de_receita_bruta()?)?,
        vec![
            Some(true),
            Some(true),
            Some(false),
            Some(false),
            Some(false),
            Some(false),
            Some(false),
            Some(false)
        ]
    );
    assert_eq!(
        avaliar(df.clone(), cst_50_a_66()?)?,
        vec![
            Some(false),
            Some(false),
            Some(true),
            Some(true),
            Some(false),
            Some(true),
            Some(true),
            Some(false)
        ]
    );
    assert_eq!(
        avaliar(df, cst_50_a_56()?)?,
        vec![
            Some(false),
            Some(false),
            Some(true),
            Some(true),
            Some(false),
            Some(false),
            Some(false),
            Some(false)
        ]
    );

    Ok(())
}

#[test]
fn operacoes_de_entrada_ou_saida_ignora_nulos_e_ajustes() -> PolarsResult<()> {
    let tipo_operacao = coluna(Left, "tipo_operacao");
    let df = df![tipo_operacao => [Some(1), Some(2), Some(3), None]]?;

    assert_eq!(
        avaliar(df, operacoes_de_entrada_ou_saida()?)?,
        vec![Some(true), Some(true), Some(false), Some(false)]
    );

    Ok(())
}

#[test]
fn aliquotas_de_receita_financeira_e_cumulativa() -> PolarsResult<()> {
    let aliq_pis = coluna(Left, "aliq_pis");
    let aliq_cof = coluna(Left, "aliq_cof");

    let df = df![
        aliq_pis => [Some(0.65), Some(0.65), Some(1.65), None],
        aliq_cof => [Some(4.0), Some(3.0), Some(7.6), Some(4.0)],
    ]?;

    assert_eq!(
        avaliar(df.clone(), aliquota_de_receita_financeira())?,
        vec![Some(true), Some(false), Some(false), Some(false)]
    );
    assert_eq!(
        avaliar(df, aliquota_de_receita_cumulativa())?,
        vec![Some(false), Some(true), Some(false), Some(false)]
    );

    Ok(())
}
