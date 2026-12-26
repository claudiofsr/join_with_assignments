use super::*;

/// Linhas de crédito fictícias com receitas P90 (fator RBNC de 90%), prontas para o rateio.
fn linhas_de_credito(csts: &[i64], bases: &[f64], meses: &[i64]) -> JoinResult<DataFrame> {
    let [bc, trib, ntrib, export, nc, cum, total] = COLUNAS_DE_VALOR;
    let n = csts.len();
    let p90 = |v: f64| vec![Some(v); n];
    Ok(df![
        "CNPJ Base" => vec!["29.456.789"; n],
        "Ano do Período de Apuração" => vec![2024i64; n],
        "Trimestre do Período de Apuração" => vec![1i64; n],
        "Mês do Período de Apuração" => meses.to_vec(),
        "Tipo de Operação" => vec![1i64; n],
        "Tipo de Crédito" => vec![1i64; n],
        coluna(Left, "cst") => csts.to_vec(),
        coluna(Left, "aliq_pis") => vec![1.65; n],
        coluna(Left, "aliq_cof") => vec![7.6; n],
        coluna(Left, "natureza") => vec![1i64; n],
        bc => bases.to_vec(),
        trib => p90(40_000.0),
        ntrib => p90(30_000.0),
        export => p90(20_000.0),
        nc => p90(90_000.0),
        cum => p90(10_000.0),
        total => p90(100_000.0),
    ]?)
}

/// Ajustes/descontos são distribuídos pelo código do crédito (floor_div 100): 1xx Tributada,
/// 2xx Não Tributada, 3xx Exportação; código nulo não recebe valor.
#[test]
fn transferir_valores_distribui_pelo_codigo_do_credito() -> JoinResult<()> {
    let cod = coluna(Left, "cod_cred");
    let val = coluna(Left, "valor_item");
    let df = df![
        cod => [Some(101i64), Some(201), Some(301), Some(206), None],
        val => [10.0, 20.0, 30.0, 40.0, 50.0],
    ]?;
    let out = df
        .lazy()
        .select([
            transferir_valores(1, "RBNC_Tributada"),
            transferir_valores(2, "RBNC_NTributada"),
            transferir_valores(3, "RBNC_Exportação"),
        ])
        .collect()?;
    let v =
        |n: &str| -> PolarsResult<Vec<Option<f64>>> { Ok(out.column(n)?.f64()?.iter().collect()) };
    assert_eq!(
        v("RBNC_Tributada")?,
        vec![Some(10.0), None, None, None, None]
    );
    assert_eq!(
        v("RBNC_NTributada")?,
        vec![None, Some(20.0), None, Some(40.0), None]
    );
    assert_eq!(
        v("RBNC_Exportação")?,
        vec![None, None, Some(30.0), None, None]
    );
    Ok(())
}

/// A natureza da BC só é mantida para CST de crédito (50 a 66); fora disso é anulada.
#[test]
fn analisar_natureza_da_bc_anula_fora_da_faixa_de_credito() -> JoinResult<()> {
    let cst = coluna(Left, "cst");
    let nat = coluna(Left, "natureza");
    let df = df![
        cst => [Some(50i64), Some(56), Some(60), Some(66), Some(49), Some(70), Some(200), None],
        nat => vec![1i64; 8],
    ]?;
    let out = df.lazy().select([analisar_natureza_da_bc()?]).collect()?;
    let obtido: Vec<Option<i64>> = out.column(nat)?.i64()?.iter().collect();
    assert_eq!(
        obtido,
        vec![Some(1), Some(1), Some(1), Some(1), None, None, None, None]
    );
    Ok(())
}

/// Regressão do fechamento vertical: após o rateio, a soma (CST 200) da base líquida
/// é igual à soma das bases líquidas das naturezas, e Total = líquida + excluída.
#[test]
fn soma_da_base_liquida_fecha_verticalmente_com_as_naturezas() -> JoinResult<()> {
    let entrada = linhas_de_credito(&[53, 53, 50], &[1000.0, 500.0, 400.0], &[1, 1, 1])?;
    let rateado = ratear_bc_dos_creditos_conforme_receita_segregada(entrada.lazy())?;
    let resultado =
        adicionar_linhas_de_soma_da_bc_dos_creditos(rateado, argumentos_de_uniao())?.collect()?;
    let cst = coluna(Left, "cst");
    let [bc, _, _, _, nc, cum, total] = COLUNAS_DE_VALOR;
    let soma = resultado
        .clone()
        .lazy()
        .filter(col(cst).eq(lit(200i64)))
        .collect()?;
    let origens = resultado
        .lazy()
        .filter(col(cst).lt(lit(100i64)))
        .collect()?;
    assert_eq!(soma.height(), 1);
    assert_eq!(soma.column(bc)?.f64()?.get(0), Some(1750.0));
    assert_eq!(soma.column(nc)?.f64()?.get(0), Some(1750.0));
    assert_eq!(soma.column(cum)?.f64()?.get(0), Some(150.0));
    assert_eq!(soma.column(total)?.f64()?.get(0), Some(1900.0));
    let soma_das_naturezas: f64 = origens.column(bc)?.f64()?.sum().unwrap_or(0.0);
    assert!((soma_das_naturezas - 1750.0).abs() < 1e-6);
    Ok(())
}

/// O acumulado trimestral da base líquida soma as parcelas não cumulativas dos meses.
#[test]
fn trimestral_acumula_a_base_liquida_dos_meses() -> JoinResult<()> {
    let entrada = linhas_de_credito(&[53, 53, 53], &[1000.0, 1000.0, 1000.0], &[1, 2, 3])?;
    let rateado = ratear_bc_dos_creditos_conforme_receita_segregada(entrada.lazy())?;
    let resultado = adicionar_valores_trimestrais(rateado, argumentos_de_uniao())?.collect()?;
    let mes = "Mês do Período de Apuração";
    let [bc, _, _, _, nc, cum, total] = COLUNAS_DE_VALOR;
    let trim = resultado.lazy().filter(col(mes).is_null()).collect()?;
    assert_eq!(trim.height(), 1);
    assert_eq!(trim.column(bc)?.f64()?.get(0), Some(2700.0));
    assert_eq!(trim.column(nc)?.f64()?.get(0), Some(2700.0));
    assert_eq!(trim.column(cum)?.f64()?.get(0), Some(300.0));
    assert_eq!(trim.column(total)?.f64()?.get(0), Some(3000.0));
    Ok(())
}

/// Revenda rateada para receita não tributada: CST 50/54 e grupo 100 somente na auditoria.
#[test]
fn auditoria_reclassifica_o_rateio_de_bens_para_revenda() -> JoinResult<()> {
    let cod = coluna(Left, "cod_cred");
    let cst = coluna(Left, "cst");
    let df = df![
        coluna(Left, "natureza") => [1i64, 1, 1, 2],
        cst => [53i64, 56, 52, 53],
        cod => [201i64, 208, 301, 201],
        // Só a revenda (natureza 01, CST 51/53/55/56) com saídas tributadas.
        RECLASSIFICAVEL => [true, true, false, false],
    ]?;

    let avaliar = |auditar: bool| -> JoinResult<(Vec<i64>, Vec<i64>)> {
        let resultado = df
            .clone()
            .lazy()
            .with_columns(reclassificar_revenda(auditar)?)
            .collect()?;
        let valores = |nome: &str| -> JoinResult<Vec<i64>> {
            Ok(resultado.column(nome)?.i64()?.iter().flatten().collect())
        };
        Ok((valores(cst)?, valores(cod)?))
    };

    assert_eq!(
        avaliar(true)?,
        (vec![50, 54, 52, 53], vec![101, 108, 301, 201])
    );
    assert_eq!(
        avaliar(false)?,
        (vec![53, 56, 52, 53], vec![201, 208, 301, 201])
    );
    Ok(())
}
