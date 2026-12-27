//! Situações 03 e 07: alcance por documento e por importação (dados fictícios).
//!
//! `cargo test -- --show-output tests_situacoes_03_e_07`

use super::*;

const SEM_DIREITO: &str = "NCM 00000000 : Alíquota Zero - Lei fictícia.";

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

/// Documento pareado fictício: (verificação, NCM, descrição) da NFe.
type Documento = (Option<&'static str>, &'static str, &'static str);

#[test]
fn situacao03_exige_documento_pareado_com_ncm_e_descricao() -> JoinResult<()> {
    let documentos: [Documento; 4] = [
        (Some("Valores iguais"), "4901.99.00", "LIVRO DE HISTORIA"),
        (None, "4901.99.00", "LIVRO DE HISTORIA"), // sem documento pareado
        (Some("Valores iguais"), "4901.99.00", "CADERNO"), // descrição não condiz
        (Some("Valores iguais"), "9403.60.00", "LIVRO"), // NCM sem alíquota zero
    ];
    let n = documentos.len();

    let mut df = linhas(&[1102; 4], &[None; 4])?;
    for (nome, valores) in [
        (
            coluna(Middle, "verificacao"),
            documentos.map(|d| d.0).to_vec(),
        ),
        (coluna(Right, "ncm"), documentos.map(|d| Some(d.1)).to_vec()),
        (
            coluna(Right, "descricao_mercadoria"),
            documentos.map(|d| Some(d.2)).to_vec(),
        ),
        (coluna(Right, "origem"), vec![Some("NFe"); n]),
        (coluna(Right, "cfop"), vec![None; n]),
    ] {
        df.with_column(Column::new(nome.into(), valores))?;
    }
    let df = df.lazy().with_columns([
        lit(2).alias(coluna(Left, "natureza")),
        col(coluna(Right, "cfop")).cast(DataType::Int64),
    ]);

    let resultado = analisar_situacao03(df)?.collect()?;
    assert_eq!(bases(resultado.lazy())?, vec![0.0, 100.0, 100.0, 100.0]);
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
