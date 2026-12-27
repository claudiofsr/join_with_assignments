//! `cargo test -- --show-output tests_correlacao`

use super::*;

/// Um documento com as linhas e os valores informados.
fn documento(valores_efd: &[f64], valores_nfe: &[f64]) -> Documento {
    Documento {
        chave: "CHAVE-FICTICIA".to_string(),
        linhas_efd: (0..valores_efd.len() as u64).collect(),
        linhas_nfe: (10..10 + valores_nfe.len() as u64).collect(),
        valores_efd: valores_efd.to_vec(),
        valores_nfe: valores_nfe.to_vec(),
        ncms_efd: vec![None; valores_efd.len()],
        ncms_nfe: vec![None; valores_nfe.len()],
    }
}

#[test]
fn documento_pareia_linhas_por_valor() -> JoinResult<()> {
    let pares = documento(&[30.0, 10.0], &[10.0, 20.0, 30.0]).parear()?;
    assert_eq!(pares, [(0, 12), (1, 10)]);
    Ok(())
}

/// Itens de mesmo valor: o NCM decide, qualquer que seja a ordem dos itens.
#[test]
fn documento_desempata_pelo_ncm() -> JoinResult<()> {
    let ncm = |t: &str| Some(t.to_string());
    let mut doc = documento(&[10.0, 10.0, 10.0], &[10.0, 10.0]);
    doc.ncms_efd = vec![None, ncm("2222"), ncm("1111")];
    doc.ncms_nfe = vec![ncm("1111"), ncm("2222")];
    assert_eq!(doc.parear()?, [(1, 11), (2, 10)]);
    Ok(())
}

#[test]
fn falha_no_pareamento_informa_a_chave() {
    let erro = documento(&[f64::NAN], &[1.0]).parear().unwrap_err();
    assert!(erro.to_string().contains("CHAVE-FICTICIA"));

    let mut incompleto = documento(&[1.0, 2.0], &[1.0]);
    incompleto.linhas_efd.pop();
    assert!(incompleto.parear().is_err());
}

#[test]
fn correlacionar_linhas_por_chave() -> JoinResult<()> {
    let linhas = |v: &[u64]| Series::new("".into(), v);
    let valores = |v: &[f64]| Series::new("".into(), v);
    let ncms = |v: &[&str]| Series::new("".into(), v);
    let df = df![
        coluna(Left, "chave") => ["A", "B"],
        coluna(Left, "count_lines") => [linhas(&[1, 2]), linhas(&[3])],
        coluna(Right, "count_lines") => [linhas(&[10, 20]), linhas(&[30, 40])],
        VALORES_EFD => [valores(&[5.0, 7.0]), valores(&[9.0])],
        VALORES_NFE => [valores(&[7.0, 5.0]), valores(&[1.0, 9.0])],
        coluna(Left, "ncm") => [ncms(&["1111", "2222"]), ncms(&["3333"])],
        coluna(Right, "ncm") => [ncms(&["2222", "1111"]), ncms(&["4444", "3333"])],
    ]?;

    let obtido = correlacionar_linhas(&df)?;
    let esperado = df![
        coluna(Left, "chave") => ["A", "A", "B"],
        coluna(Left, "count_lines") => [1u64, 2, 3],
        coluna(Right, "count_lines") => [20u64, 10, 40],
    ]?;
    assert_eq!(obtido, esperado);
    Ok(())
}
