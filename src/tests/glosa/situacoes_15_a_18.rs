use super::*;

/// Aplica `analisar` e devolve as bases de cálculo resultantes.
fn bases(df: DataFrame, analisar: fn(LazyFrame) -> JoinResult<LazyFrame>) -> JoinResult<Vec<f64>> {
    let resultado = analisar(df.lazy())?.collect()?;
    let coluna_bc = resultado.column(coluna(Left, "valor_bc"))?;
    Ok(coluna_bc.f64()?.iter().flatten().collect())
}

/// Operações de crédito com base 100,00 e as colunas de entrada informadas.
fn entradas(csts: &[i32], naturezas: &[i32], cfops: &[i32]) -> JoinResult<DataFrame> {
    let n = csts.len();
    Ok(df![
        coluna(Left, "tipo_operacao") => vec![1i32; n],
        coluna(Left, "cst") => csts.to_vec(),
        coluna(Left, "natureza") => naturezas.to_vec(),
        coluna(Left, "cfop") => cfops.to_vec(),
        coluna(Left, "valor_bc") => vec![100.0f64; n],
        coluna(Middle, "glosar") => vec![None::<&str>; n],
    ]?)
}

#[test]
fn situacoes15_e_16_glosam_pelo_cfop_de_entrada() -> JoinResult<()> {
    // Transferências, saídas sem aquisição onerosa (bonificação, retornos,
    // armazenagem) e aquisições (compra e industrialização efetuada por outra empresa).
    let cfops = [
        1152, 2409, 1910, 2917, 1902, 2925, 1554, 1664, 1414, 1102, 1124,
    ];
    let n = cfops.len();
    let df = entradas(&vec![50; n], &vec![1; n], &cfops)?;
    let base_apos = |glosadas: std::ops::Range<usize>| -> Vec<f64> {
        (0..n)
            .map(|i| if glosadas.contains(&i) { 0.0 } else { 100.0 })
            .collect()
    };

    assert_eq!(bases(df.clone(), analisar_situacao15)?, base_apos(0..2));
    assert_eq!(bases(df, analisar_situacao16)?, base_apos(2..9));
    Ok(())
}

#[test]
fn situacao17_glosa_pessoa_fisica_sem_alcancar_presumido_e_devolucao() -> JoinResult<()> {
    let mut df = entradas(&[50, 60, 50, 50], &[2, 2, 12, 2], &[1102; 4])?;
    let cpf = Some("000.000.000-00");
    df.with_column(Column::new(
        coluna(Left, "cpf_particip").into(),
        [cpf, cpf, cpf, None],
    ))?;
    df.with_column(Column::new(
        coluna(Left, "cnpj_particip").into(),
        [None::<&str>; 4],
    ))?;

    assert_eq!(
        bases(df, analisar_situacao17)?,
        vec![0.0, 100.0, 100.0, 100.0]
    );
    Ok(())
}

/// Situação 18: entradas e saídas fictícias de revenda; retorna as linhas sinalizadas.
fn sinalizadas_na_situacao18(saidas: &[(i32, i32, &str)], cst: i32) -> JoinResult<bool> {
    let n = saidas.len() + 1;
    let mut tipos = vec![1i32];
    let mut csts = vec![cst];
    let mut cfops = vec![1102];
    let mut ncms = vec!["6109.10.00"];
    for &(cst_da_saida, cfop, ncm) in saidas {
        tipos.push(2);
        csts.push(cst_da_saida);
        cfops.push(cfop);
        ncms.push(ncm);
    }

    let df = df![
        coluna(Left, "tipo_operacao") => tipos,
        coluna(Left, "cst") => csts,
        coluna(Left, "natureza") => vec![1i32; n],
        coluna(Left, "cfop") => cfops,
        coluna(Left, "ncm") => ncms,
        coluna(Left, "contribuinte_cnpj") => vec!["11.222.333/0001-81"; n],
        coluna(Left, "valor_bc") => vec![100.0f64; n],
        coluna(Middle, "glosar") => vec![None::<&str>; n],
    ]?;

    let resultado = analisar_situacao18(df.lazy())?.collect()?;
    let base = resultado.column(coluna(Left, "valor_bc"))?.f64()?;
    assert_eq!(base.get(0), Some(100.0), "a base não é alterada");

    let mensagem = resultado.column(coluna(Middle, "glosar"))?.str()?.get(0);
    Ok(mensagem.is_some_and(|m| m.starts_with("Situação 18:")))
}

#[test]
fn situacao18_exige_saida_tributada_e_nenhuma_sem_pagamento() -> JoinResult<()> {
    const NCM: &str = "6109.10.00";
    let tributada = (1, 5102, NCM);
    let aliquota_zero = (6, 5102, NCM);
    let exportacao = (8, 7102, NCM);

    assert!(sinalizadas_na_situacao18(&[tributada], 53)?);
    assert!(!sinalizadas_na_situacao18(&[], 53)?, "sem saída");
    assert!(!sinalizadas_na_situacao18(&[(1, 5102, "4901.99.00")], 53)?);
    assert!(!sinalizadas_na_situacao18(&[tributada, aliquota_zero], 53)?);
    assert!(!sinalizadas_na_situacao18(&[tributada, exportacao], 53)?);
    assert!(sinalizadas_na_situacao18(&[tributada, exportacao], 56)?);
    assert!(!sinalizadas_na_situacao18(&[tributada, aliquota_zero], 56)?);
    assert!(!sinalizadas_na_situacao18(&[tributada], 50)?);
    Ok(())
}

/// Converte para data as colunas de texto informadas.
fn com_datas(df: DataFrame, colunas: &[&str]) -> JoinResult<LazyFrame> {
    let datas: Vec<Expr> = colunas
        .iter()
        .map(|nome| col(*nome).str().to_date(StrptimeOptions::default()))
        .collect();
    Ok(df.lazy().with_columns(datas))
}

#[test]
fn situacao02_usa_a_data_da_efd_quando_nao_ha_nfe() -> JoinResult<()> {
    let data_emissao = coluna(Left, "data_emissao");
    let dia_emissao = coluna(Right, "dia_emissao");
    let pa = coluna(Left, "pa");

    let mut df = entradas(&[50; 3], &[2, 9, 2], &[1102; 3])?;
    for (nome, valores) in [
        (pa, ["2025-06-01"; 3]),
        (PERIODO_DE_APURACAO_INICIAL, ["2025-01-01"; 3]),
        (PERIODO_DE_APURACAO_FINAL, ["2025-12-31"; 3]),
        // Documento antigo; depreciação; documento dentro da tolerância.
        (data_emissao, ["2025-01-10", "2019-01-10", "2025-04-10"]),
    ] {
        df.with_column(Column::new(nome.into(), valores))?;
    }
    df.with_column(Column::new(dia_emissao.into(), [None::<&str>; 3]))?;

    let datas = [
        pa,
        PERIODO_DE_APURACAO_INICIAL,
        PERIODO_DE_APURACAO_FINAL,
        data_emissao,
        dia_emissao,
    ];
    let df = com_datas(df, &datas)?.collect()?;

    assert_eq!(bases(df, glosar_extemporaneo)?, vec![0.0, 100.0, 100.0]);
    Ok(())
}

#[test]
fn situacao07_glosa_revenda_de_monofasico_sem_nfe() -> JoinResult<()> {
    let mut df = entradas(&[50, 50], &[1, 2], &[1102; 2])?;
    df.with_column(Column::new(
        INCIDENCIA_MONOFASICA.into(),
        ["Incidência Monofásica"; 2],
    ))?;
    df.with_column(Column::new(coluna(Left, "ncm").into(), ["3303.00.10"; 2]))?;

    assert_eq!(bases(df, analisar_situacao07)?, vec![0.0, 100.0]);
    Ok(())
}
