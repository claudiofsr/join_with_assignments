use super::*;

/// Base de CNPJ fictícia.
const CNPJ_FICTICIO: &str = "29.456.789";
const MES: &str = "Mês do Período de Apuração";

/// Naturezas das linhas de saldo dos meses 1, 2 e 3 e do trimestre (nesta ordem).
///
/// * `naturezas`: (Crédito Disponível, Saldo), por exemplo (221, 301);
/// * `partes`: crédito Tributada, Não Tributada e de Exportação, em cada mês.
fn naturezas_do_saldo(naturezas: (i64, i64), partes: [[f64; 3]; 3]) -> JoinResult<Vec<i64>> {
    let nat = coluna(Left, "natureza");
    let total: [f64; 3] = std::array::from_fn(|m| partes.iter().map(|p| p[m]).sum());
    let com_trimestre =
        |meses: [f64; 3]| -> Vec<f64> { vec![meses[0], meses[1], meses[2], meses.iter().sum()] };

    let mut colunas: Vec<Column> = vec![
        Column::new("CNPJ Base".into(), [CNPJ_FICTICIO; 4]),
        Column::new("Ano do Período de Apuração".into(), [2024i64; 4]),
        Column::new("Trimestre do Período de Apuração".into(), [1i64; 4]),
        Column::new(MES.into(), [Some(1i64), Some(2), Some(3), None]),
        Column::new("Tipo de Operação".into(), [6i64; 4]),
        Column::new("Tipo de Crédito".into(), [None::<i64>; 4]),
        Column::new(coluna(Left, "cst").into(), [405i64; 4]),
        Column::new(coluna(Left, "aliq_pis").into(), [None::<f64>; 4]),
        Column::new(coluna(Left, "aliq_cof").into(), [None::<f64>; 4]),
        Column::new(nat.into(), [naturezas.0; 4]),
    ];
    for (nome, valores) in COLUNAS_DE_VALOR.iter().zip([
        com_trimestre(total),
        com_trimestre(partes[0]),
        com_trimestre(partes[1]),
        com_trimestre(partes[2]),
        com_trimestre(total),
        com_trimestre([0.0; 3]),
        com_trimestre(total),
    ]) {
        colunas.push(Column::new((*nome).into(), valores));
    }

    let entrada = DataFrame::new(4, colunas)?;
    let saida = adicionar_saldo_passivel_de_ressarcimento(entrada.lazy(), argumentos_de_uniao())?
        .filter(
            col(nat)
                .gt_eq(lit(naturezas.1))
                .and(col(nat).lt_eq(lit(naturezas.1 + 3))),
        )
        .sort_by_exprs(
            vec![col(MES)],
            SortMultipleOptions::default().with_nulls_last(true),
        )
        .collect()?;

    Ok(saida.column(nat)?.i64()?.iter().flatten().collect())
}

const ZERO: [f64; 3] = [0.0; 3];

#[test]
/// Somente receita Tributada: o crédito só admite desconto (301).
fn credito_vinculado_somente_a_receita_tributada_e_passivel_de_desconto() -> JoinResult<()> {
    let obtido = naturezas_do_saldo((221, 301), [[100.0, 50.0, 0.0], ZERO, ZERO])?;

    assert_eq!(obtido, vec![301, 301, 301, 301]);

    Ok(())
}

#[test]
/// Somente Não Tributada ou Exportação (sem Tributada): passível de ressarcimento (303); com Tributada também: 304.
fn saldo_positivo_com_receita_nao_tributada_ou_exportacao_e_passivel_de_ressarcimento()
-> JoinResult<()> {
    let partes = [[100.0, 0.0, 0.0], [0.0, 50.0, 0.0], [0.0, 0.0, 20.0]];
    let obtido = naturezas_do_saldo((221, 301), partes)?;

    // Mês 1: só Tributada; mês 2: só Não Tributada; mês 3: só Exportação; trimestre: as três.
    assert_eq!(obtido, vec![301, 303, 303, 304]);

    Ok(())
}

#[test]
/// Crédito vinculado à receita Tributada e à Não Tributada: passível de desconto ou ressarcimento (304).
fn credito_vinculado_a_receita_tributada_e_nao_tributada_e_passivel_de_desconto_ou_ressarcimento()
-> JoinResult<()> {
    let partes = [[100.0, 0.0, 0.0], [50.0, 0.0, 0.0], ZERO];
    let obtido = naturezas_do_saldo((221, 301), partes)?;

    assert_eq!(obtido, vec![304, 301, 301, 304]);

    Ok(())
}

#[test]
/// Saldo negativo é débito (contribuição a recolher), mesmo com crédito vinculado à receita Não Tributada.
fn saldo_negativo_e_contribuicao_a_recolher() -> JoinResult<()> {
    let partes = [[-500.0, 300.0, 0.0], [100.0, 0.0, 0.0], ZERO];
    let obtido = naturezas_do_saldo((221, 301), partes)?;

    // Mês 1: -500 + 100 = -400 (débito); mês 2: 300 só da Tributada (desconto); mês 3: nulo;
    // trimestre: -200 + 100 = -100 (débito).
    assert_eq!(obtido, vec![302, 301, 301, 302]);

    Ok(())
}

#[test]
/// COFINS usa as naturezas 305 a 308.
fn cofins_usa_as_naturezas_305_a_308() -> JoinResult<()> {
    let partes = [[-100.0, 0.0, 0.0], [0.0, 30.0, 0.0], ZERO];
    let obtido = naturezas_do_saldo((225, 305), partes)?;
    let misto = naturezas_do_saldo((225, 305), [[10.0, 0.0, 0.0], [5.0, 0.0, 0.0], ZERO])?;
    assert_eq!(misto, vec![308, 305, 305, 308]);

    assert_eq!(obtido, vec![306, 307, 305, 306]);

    Ok(())
}
