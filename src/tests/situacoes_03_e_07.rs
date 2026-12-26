//! Situações 03 e 07: alcance por documento e por importação (dados fictícios).
//!
//! `cargo test -- --show-output tests_situacoes_03_e_07`

use super::*;

const SEM_DIREITO: &str = "NCM 00000000 : Alíquota Zero - Lei fictícia.";
const DRAWBACK: &str = "NCM 00000000 : Alíquota Zero - Drawback Integrado.";

/// Linhas de crédito sem documento pareado, com o enquadramento já atribuído.
fn linhas(cfops: &[i32], enquadramentos: &[Option<&str>]) -> JoinResult<DataFrame> {
    let n = cfops.len();
    let mut df = df![
        coluna(Left, "tipo_operacao") => vec![1i32; n],
        coluna(Left, "cst") => vec![50i32; n],
        coluna(Left, "natureza") => vec![1i32; n],
        coluna(Left, "cfop") => cfops.to_vec(),
        coluna(Left, "valor_bc") => vec![100.0f64; n],
        coluna(Middle, "glosar") => vec![None::<&str>; n],
        ALIQUOTA_ZERO => enquadramentos.to_vec(),
        INCIDENCIA_MONOFASICA => enquadramentos.to_vec(),
        coluna(Left, "ncm") => vec!["0000.00.00"; n],
    ]?;
    for nome in [
        coluna(Middle, "verificacao"),
        coluna(Right, "origem"),
        coluna(Right, "regime_tributario"),
        coluna(Right, "cfop"),
        coluna(Right, "aliq_pis"),
        coluna(Right, "aliq_cof"),
    ] {
        df.with_column(Column::full_null(nome.into(), n, &DataType::Null))?;
    }
    Ok(df
        .lazy()
        .with_columns([
            col(coluna(Right, "origem")).cast(DataType::String),
            col(coluna(Right, "regime_tributario")).cast(DataType::Int64),
            col(coluna(Right, "cfop")).cast(DataType::Int64),
            col(coluna(Right, "aliq_pis")).cast(DataType::Float64),
            col(coluna(Right, "aliq_cof")).cast(DataType::Float64),
            lit("2025-01-01")
                .str()
                .to_date(StrptimeOptions::default())
                .alias(coluna(Left, "pa")),
        ])
        .collect()?)
}

fn bases(lf: LazyFrame) -> JoinResult<Vec<f64>> {
    let df = lf.collect()?;
    Ok(df
        .column(coluna(Left, "valor_bc"))?
        .f64()?
        .iter()
        .flatten()
        .collect())
}

#[test]
fn situacao03_sem_documento() -> JoinResult<()> {
    // Sem enquadramento (só o NCM não basta): nada muda. Drawback exige documento.
    let df = linhas(&[1102; 3], &[Some(SEM_DIREITO), None, Some(DRAWBACK)])?;
    // Natureza 02 (insumo): a revenda monofásica pertence à Situação 07.
    let df = df
        .lazy()
        .with_columns([
            lit(2).alias(coluna(Left, "natureza")),
            lit(NULL)
                .cast(DataType::String)
                .alias(INCIDENCIA_MONOFASICA),
        ])
        .collect()?;

    let resultado = analisar_situacao03(df.lazy(), true)?.collect()?;
    let mensagem = resultado.column(coluna(Middle, "glosar"))?.str()?;
    println!("{:?}", mensagem.get(0));
    assert!(mensagem.get(0).is_some_and(|m| {
        m.contains("Sem documento fiscal pareado") && !m.contains("foram constatadas")
    }));
    assert_eq!(bases(resultado.lazy())?, vec![0.0, 100.0, 100.0]);
    Ok(())
}

#[test]
fn situacao07_nao_alcanca_importacao_nem_item_sem_enquadramento() -> JoinResult<()> {
    let df = linhas(
        &[1102, 3102, 1102],
        &[Some(SEM_DIREITO), Some(SEM_DIREITO), None],
    )?;

    assert_eq!(
        bases(analisar_situacao07(df.lazy())?)?,
        vec![0.0, 100.0, 100.0]
    );
    Ok(())
}

#[test]
fn situacao07_bebidas_frias_so_alcancam_o_varejista() -> JoinResult<()> {
    let bebida = "NCM 2202.10.00 : Incidência Monofásica - Lei nº 13.097/2015, Arts. 14 e 25.";
    let df = linhas(&[1102], &[Some(bebida)])?;

    // Padrão: contribuinte não varejista, com direito ao crédito (art. 30).
    assert_eq!(bases(analisar_situacao07(df.clone().lazy())?)?, vec![100.0]);
    assert_eq!(
        bases(glosar_bebidas_frias(df.clone().lazy(), false)?)?,
        vec![100.0]
    );
    assert_eq!(bases(glosar_bebidas_frias(df.lazy(), true)?)?, vec![0.0]);
    Ok(())
}
