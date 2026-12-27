use super::*;

/// Receitas fictícias com fator RBNC de 90%: Tributada 40.000, Não Tributada 30.000,
/// Exportação 20.000, Não Cumulativa 90.000, Cumulativa 10.000, Total 100.000.
const P90: Option<[f64; 6]> = Some([40_000.0, 30_000.0, 20_000.0, 90_000.0, 10_000.0, 100_000.0]);

/// Executa o rateio e a etapa 3 sobre linhas (CST, base declarada, receitas).
///
/// As receitas seguem a ordem de COLUNAS_DE_VALOR[1..]; None simula ausência de receita.
fn ratear(linhas: &[(i64, f64, Option<[f64; 6]>)]) -> JoinResult<DataFrame> {
    let csts: Vec<i64> = linhas.iter().map(|l| l.0).collect();
    let bases: Vec<f64> = linhas.iter().map(|l| l.1).collect();
    let mut colunas: Vec<Column> = vec![
        Column::new(coluna(Left, "cst").into(), csts),
        Column::new(COLUNAS_DE_VALOR[0].into(), bases),
    ];
    for (i, nome) in COLUNAS_DE_VALOR[1..].iter().enumerate() {
        let valores: Vec<Option<f64>> = linhas.iter().map(|l| l.2.map(|r| r[i])).collect();
        colunas.push(Column::new((*nome).into(), valores));
    }
    let entrada = DataFrame::new(linhas.len(), colunas)?;
    Ok(
        ratear_bc_dos_creditos_conforme_receita_segregada(entrada.lazy())?
            .round_float_columns(4)
            .collect()?,
    )
}

fn valores(df: &DataFrame, nome: &str) -> PolarsResult<Vec<Option<f64>>> {
    Ok(df.column(nome)?.f64()?.iter().collect())
}

/// Regressão (etapa 3): CST 53 recebe a base líquida (90% de 100.000); CST 50
/// (apropriação direta) e linha sem receita preservam o valor declarado.
#[test]
fn base_de_calculo_das_linhas_de_credito_e_liquida() -> JoinResult<()> {
    let df = ratear(&[
        (53, 100_000.0, P90),
        (50, 50_000.0, P90),
        (53, 7_000.0, None),
    ])?;
    let [bc, trib, ntrib, export, nc, cum, total] = COLUNAS_DE_VALOR;
    assert_eq!(
        valores(&df, bc)?,
        vec![Some(90_000.0), Some(50_000.0), Some(7_000.0)]
    );
    assert_eq!(
        valores(&df, trib)?,
        vec![Some(51428.5714), Some(50_000.0), None]
    );
    assert_eq!(valores(&df, ntrib)?, vec![Some(38571.4286), None, None]);
    assert_eq!(valores(&df, export)?, vec![None, None, None]);
    assert_eq!(
        valores(&df, nc)?,
        vec![Some(90_000.0), Some(50_000.0), None]
    );
    assert_eq!(valores(&df, cum)?, vec![Some(10_000.0), None, None]);
    assert_eq!(
        valores(&df, total)?,
        vec![Some(100_000.0), Some(50_000.0), None]
    );
    Ok(())
}

/// Apropriação direta (CSTs 51, 52, 60, 61 e 62): a base declarada é integralmente
/// não cumulativa e permanece inalterada pela etapa 3.
#[test]
fn apropriacao_direta_preserva_a_base_declarada() -> JoinResult<()> {
    let df = ratear(&[
        (51, 100_000.0, P90),
        (52, 200_000.0, P90),
        (60, 300_000.0, P90),
        (61, 400_000.0, P90),
        (62, 500_000.0, P90),
    ])?;
    let [bc, trib, ntrib, export, nc, cum, total] = COLUNAS_DE_VALOR;
    let bases = vec![
        Some(100_000.0),
        Some(200_000.0),
        Some(300_000.0),
        Some(400_000.0),
        Some(500_000.0),
    ];
    assert_eq!(valores(&df, bc)?, bases);
    assert_eq!(valores(&df, nc)?, bases);
    assert_eq!(valores(&df, total)?, bases);
    assert_eq!(valores(&df, cum)?, vec![None; 5]);
    assert_eq!(
        valores(&df, trib)?,
        vec![None, None, Some(300_000.0), None, None]
    );
    assert_eq!(
        valores(&df, ntrib)?,
        vec![Some(100_000.0), None, None, Some(400_000.0), None]
    );
    assert_eq!(
        valores(&df, export)?,
        vec![None, Some(200_000.0), None, None, Some(500_000.0)]
    );
    Ok(())
}

/// Demais CSTs de rateio (54, 55, 56 e 63 a 66): base líquida de 90.000 (90% de 100.000)
/// e destinação conforme o subgrupo de cada CST.
#[test]
fn csts_de_rateio_recebem_a_base_liquida() -> JoinResult<()> {
    let df = ratear(&[
        (54, 100_000.0, P90),
        (55, 100_000.0, P90),
        (56, 100_000.0, P90),
        (63, 100_000.0, P90),
        (64, 100_000.0, P90),
        (65, 100_000.0, P90),
        (66, 100_000.0, P90),
    ])?;
    let [bc, trib, ntrib, export, nc, cum, total] = COLUNAS_DE_VALOR;
    assert_eq!(valores(&df, bc)?, vec![Some(90_000.0); 7]);
    assert_eq!(valores(&df, nc)?, vec![Some(90_000.0); 7]);
    assert_eq!(valores(&df, cum)?, vec![Some(10_000.0); 7]);
    assert_eq!(valores(&df, total)?, vec![Some(100_000.0); 7]);
    assert_eq!(
        valores(&df, trib)?,
        vec![
            Some(60_000.0),
            None,
            Some(40_000.0),
            Some(51428.5714),
            Some(60_000.0),
            None,
            Some(40_000.0)
        ]
    );
    assert_eq!(
        valores(&df, ntrib)?,
        vec![
            None,
            Some(54_000.0),
            Some(30_000.0),
            Some(38571.4286),
            None,
            Some(54_000.0),
            Some(30_000.0)
        ]
    );
    assert_eq!(
        valores(&df, export)?,
        vec![
            Some(30_000.0),
            Some(36_000.0),
            Some(20_000.0),
            None,
            Some(30_000.0),
            Some(36_000.0),
            Some(20_000.0)
        ]
    );
    Ok(())
}

/// Receita Bruta Total zerada (não nula): o rateio não se aplica, nada é dividido
/// por zero e o valor declarado é preservado.
#[test]
fn receita_total_zerada_preserva_o_valor_declarado() -> JoinResult<()> {
    let zero = Some([0.0; 6]);
    let df = ratear(&[(53, 7_000.0, zero), (50, 5_000.0, zero)])?;
    let [bc, ..] = COLUNAS_DE_VALOR;
    assert_eq!(valores(&df, bc)?, vec![Some(7_000.0), Some(5_000.0)]);
    for nome in &COLUNAS_DE_VALOR[1..] {
        assert_eq!(valores(&df, nome)?, vec![Some(0.0), Some(0.0)], "{nome}");
    }
    Ok(())
}

/// Receita não cumulativa zerada (fator 0%): o crédito rateado (CST 53) é integralmente
/// excluído (base líquida 0); a apropriação direta (CST 50) ignora o fator e é preservada.
#[test]
fn rbnc_zerada_exclui_o_credito_rateado_e_preserva_o_direto() -> JoinResult<()> {
    let sem_rbnc = Some([0.0, 0.0, 0.0, 0.0, 10_000.0, 10_000.0]);
    let df = ratear(&[(53, 100_000.0, sem_rbnc), (50, 100_000.0, sem_rbnc)])?;
    let [bc, trib, _, _, nc, cum, total] = COLUNAS_DE_VALOR;
    assert_eq!(valores(&df, bc)?, vec![Some(0.0), Some(100_000.0)]);
    assert_eq!(valores(&df, nc)?, vec![Some(0.0), Some(100_000.0)]);
    assert_eq!(valores(&df, cum)?, vec![Some(100_000.0), None]);
    assert_eq!(valores(&df, total)?, vec![Some(100_000.0), Some(100_000.0)]);
    assert_eq!(valores(&df, trib)?, vec![Some(0.0), Some(100_000.0)]);
    Ok(())
}

/// Subgrupo Tributada + Não Tributada zerado com RBNC positiva (item (a), destinação
/// pendente de decisão): a etapa 3 permanece válida — base líquida = RBNC (2/3 de
/// 100.000) e a base declarada permanece em Total.
#[test]
fn subgrupo_zerado_mantem_a_base_liquida_igual_a_rbnc() -> JoinResult<()> {
    let so_exportacao = Some([0.0, 0.0, 20_000.0, 20_000.0, 10_000.0, 30_000.0]);
    let df = ratear(&[(53, 100_000.0, so_exportacao)])?;
    let [bc, _, _, _, nc, cum, total] = COLUNAS_DE_VALOR;
    assert_eq!(valores(&df, bc)?, vec![Some(66666.6667)]);
    assert_eq!(valores(&df, nc)?, vec![Some(66666.6667)]);
    assert_eq!(valores(&df, cum)?, vec![Some(33333.3333)]);
    assert_eq!(valores(&df, total)?, vec![Some(100000.0)]);
    Ok(())
}

/// Base negativa (devoluções/estornos): a proporcionalidade preserva o sinal;
/// a base líquida é -27.000 (90% de -30.000).
#[test]
fn base_negativa_preserva_o_sinal_na_base_liquida() -> JoinResult<()> {
    let df = ratear(&[(53, -30_000.0, P90)])?;
    let [bc, trib, ntrib, _, nc, cum, total] = COLUNAS_DE_VALOR;
    assert_eq!(valores(&df, bc)?, vec![Some(-27_000.0)]);
    assert_eq!(valores(&df, trib)?, vec![Some(-15428.5714)]);
    assert_eq!(valores(&df, ntrib)?, vec![Some(-11571.4286)]);
    assert_eq!(valores(&df, nc)?, vec![Some(-27_000.0)]);
    assert_eq!(valores(&df, cum)?, vec![Some(-3_000.0)]);
    assert_eq!(valores(&df, total)?, vec![Some(-30_000.0)]);
    Ok(())
}
