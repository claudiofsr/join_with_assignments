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
        descricoes_efd: vec![None; valores_efd.len()],
        descricoes_nfe: vec![None; valores_nfe.len()],
        aliq_pis_nfe: vec![None; valores_nfe.len()],
        aliq_cof_nfe: vec![None; valores_nfe.len()],
        origens_nfe: vec![Some("NFe".to_string()); valores_nfe.len()],
        regimes_nfe: vec![Some(3); valores_nfe.len()],
        cfops_nfe: vec![Some(5102); valores_nfe.len()],
    }
}

/// Somente os pares `(linha EFD, linha Doc)` com item próprio.
fn linhas(pares: Vec<Par>) -> Vec<(u64, u64)> {
    pares
        .into_iter()
        .filter_map(|par| par.nfe.map(|nfe| (par.efd, nfe)))
        .collect()
}

#[test]
fn documento_pareia_linhas_por_valor() -> JoinResult<()> {
    let pares = linhas(documento(&[30.0, 10.0], &[10.0, 20.0, 30.0]).parear()?);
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
    assert_eq!(linhas(doc.parear()?), [(1, 11), (2, 10)]);
    Ok(())
}

/// Mesmo valor e mesmo NCM: a descrição decide (NCM > Descrição).
#[test]
fn documento_desempata_pela_descricao() -> JoinResult<()> {
    let ncm = |t: &str| Some(t.to_string());
    let mut doc_desc = documento(&[10.0, 10.0], &[10.0, 10.0]);
    doc_desc.ncms_efd = vec![ncm("4901.99.00"), ncm("4901.99.00")];
    doc_desc.ncms_nfe = vec![ncm("4901.99.00"), ncm("4901.99.00")];
    doc_desc.descricoes_efd = vec![
        normalizar_texto("LIVRO DE HISTORIA"),
        normalizar_texto("CADERNO"),
    ];
    doc_desc.descricoes_nfe = vec![
        normalizar_texto("CADERNO ESCOLAR"),
        normalizar_texto("LIVRO DE HISTORIA VOL 1"),
    ];
    assert_eq!(linhas(doc_desc.parear()?), [(0, 11), (1, 10)]);
    Ok(())
}

/// Grupo conciliado: homogêneo sobrevive; misto descarta vínculo (`nfe: None`).
#[test]
fn grupo_conciliado_homogeneo_sobrevive_e_misto_descarta_vinculo() -> JoinResult<()> {
    let ncm = |t: &str| Some(t.to_string());
    let desc = normalizar_texto;

    let mut homogeneo = documento(&[100.0], &[60.0, 40.0]);
    homogeneo.ncms_efd = vec![ncm("4901.99.00")];
    homogeneo.ncms_nfe = vec![ncm("4901.99.00"), ncm("4901.99.00")];
    homogeneo.descricoes_nfe = vec![desc("LIVRO DE HISTORIA"), desc("LIVRO DE GEOGRAFIA")];
    homogeneo.aliq_pis_nfe = vec![Some(0.0), Some(0.0)];
    homogeneo.aliq_cof_nfe = vec![Some(0.0), Some(0.0)];
    let pares_hom = homogeneo.parear()?;
    assert!(pares_hom[0].nfe.is_some());
    assert!(
        pares_hom[0]
            .nota
            .as_deref()
            .is_some_and(|n| !n.contains("conferir"))
    );

    let mut misto = documento(&[100.0], &[60.0, 40.0]);
    misto.ncms_efd = vec![ncm("4901.99.00")];
    misto.ncms_nfe = vec![ncm("4901.99.00"), ncm("4901.99.00")];
    misto.descricoes_nfe = vec![desc("LIVRO DE HISTORIA"), desc("CADERNO")];
    misto.aliq_pis_nfe = vec![Some(0.0), Some(1.65)];
    misto.aliq_cof_nfe = vec![Some(0.0), Some(7.60)];
    let pares_misto = misto.parear()?;
    assert_eq!(pares_misto[0].nfe, None);

    Ok(())
}

/// Empate ambíguo no Munkres descarta o vínculo inseguro (`nfe: None`); desambiguado sobrevive.
#[test]
fn empate_ambiguo_no_munkres_e_descartado_na_origem() -> JoinResult<()> {
    let ncm = |t: &str| Some(t.to_string());
    let desc = normalizar_texto;

    // Sem NCM/descrição na EFD: empate entre LIVRO (0%) e CADERNO (1.65%/7.6%).
    let mut ambiguo = documento(&[100.0], &[100.0, 100.0]);
    ambiguo.ncms_nfe = vec![ncm("4901.99.00"), ncm("4901.99.00")];
    ambiguo.descricoes_nfe = vec![desc("LIVRO DE HISTORIA"), desc("CADERNO")];
    ambiguo.aliq_pis_nfe = vec![Some(0.0), Some(1.65)];
    ambiguo.aliq_cof_nfe = vec![Some(0.0), Some(7.60)];
    assert_eq!(ambiguo.parear()?[0].nfe, None);

    // Com descrição compatível informada: empate desfeito e vínculo seguro sobrevive.
    ambiguo.descricoes_efd = vec![desc("LIVRO DE HISTORIA")];
    let pares = ambiguo.parear()?;
    assert_eq!(pares[0].nfe, Some(10));

    Ok(())
}

#[test]
fn descricao_ignora_acentos_e_unicidade_global_evita_falso_descarte() -> JoinResult<()> {
    let ncm = |t: &str| Some(t.to_string());
    let desc = normalizar_texto;

    // Acentuação diferente casa normalmente.
    let mut acentos = documento(&[10.0, 10.0], &[10.0, 10.0]);
    acentos.descricoes_efd = vec![desc("CAFÉ PILÃO 500G"), desc("AÇÚCAR CRISTAL")];
    acentos.descricoes_nfe = vec![desc("ACUCAR CRISTAL"), desc("CAFE PILAO 500G")];
    assert_eq!(linhas(acentos.parear()?), [(0, 11), (1, 10)]);

    // Unicidade global: efd[0] reivindica CADERNO (nfe[0]) por NCM; logo efd[1] só pode ser LIVRO (nfe[1]).
    let mut global = documento(&[100.0, 100.0], &[100.0, 100.0]);
    global.ncms_efd = vec![ncm("9403.60.00"), None];
    global.ncms_nfe = vec![ncm("9403.60.00"), ncm("4901.99.00")];
    global.descricoes_nfe = vec![desc("CADERNO"), desc("LIVRO DE HISTORIA")];
    global.aliq_pis_nfe = vec![Some(1.65), Some(0.0)];
    global.aliq_cof_nfe = vec![Some(7.60), Some(0.0)];
    let pares = global.parear()?;
    assert_eq!(pares[0].nfe, Some(10));
    assert_eq!(pares[1].nfe, Some(11));

    // Repartição homogênea: 2 linhas EFD para 1 item NF-e Alíquota Zero propagam base legal para a sobra.
    let mut rep = documento(&[40.0, 60.0], &[100.0]);
    rep.ncms_efd = vec![ncm("4901.99.00"), ncm("4901.99.00")];
    rep.ncms_nfe = vec![ncm("4901.99.00")];
    rep.descricoes_nfe = vec![desc("LIVRO DE HISTORIA")];
    rep.aliq_pis_nfe = vec![Some(0.0)];
    rep.aliq_cof_nfe = vec![Some(0.0)];
    let pares_rep = rep.parear()?;
    assert!(
        pares_rep
            .iter()
            .any(|p| p.nfe.is_none() && p.grupo_base_zero.is_some())
    );

    Ok(())
}

#[test]
fn prefixa_itens_identicos_repetidos_e_protege_regimes_mistos() -> JoinResult<()> {
    let ncm = |t: &str| Some(t.to_string());
    let desc = normalizar_texto;

    // 50 itens idênticos repetidos (valor, NCM, descrição) nos dois lados são pré-fixados em O(n).
    let mut doc = documento(&[100.0; 50], &[100.0; 50]);
    doc.ncms_efd = vec![ncm("4901.99.00"); 50];
    doc.ncms_nfe = vec![ncm("4901.99.00"); 50];
    doc.descricoes_efd = vec![desc("LIVRO DE HISTORIA"); 50];
    doc.descricoes_nfe = vec![desc("LIVRO DE HISTORIA"); 50];
    doc.aliq_pis_nfe = vec![Some(0.0); 50];
    doc.aliq_cof_nfe = vec![Some(0.0); 50];
    let pares = doc.parear()?;
    assert_eq!(pares.len(), 50);
    assert!(pares.iter().all(|p| p.nfe.is_some()));

    // Se o bucket repetido na NF-e mistura regimes (0% e 1.65%), não pré-fixa e descarta o vínculo.
    let mut misto = documento(&[100.0], &[100.0, 100.0]);
    misto.ncms_efd = vec![ncm("4901.99.00")];
    misto.ncms_nfe = vec![ncm("4901.99.00"), ncm("4901.99.00")];
    misto.descricoes_efd = vec![desc("LIVRO DE HISTORIA")];
    misto.descricoes_nfe = vec![desc("LIVRO DE HISTORIA"), desc("LIVRO DE HISTORIA")];
    misto.aliq_pis_nfe = vec![Some(0.0), Some(1.65)];
    misto.aliq_cof_nfe = vec![Some(0.0), Some(7.60)];
    assert_eq!(misto.parear()?[0].nfe, None);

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
        NOTA_DO_PAREAMENTO => [None::<&str>, None, None],
        GRUPO_BASE_ZERO => [None::<&str>, None, None],
        GRUPO_ZERO_LC224 => [None::<bool>, None, None],
    ]?;
    assert!(obtido.equals_missing(&esperado), "{obtido}");
    Ok(())
}

/// DataFrame agrupado por chave, sem NCM, com as linhas e valores informados.
fn agrupado(chaves: &[&str], grupos: &[[&[u64]; 2]], valores: &[[&[f64]; 2]]) -> DataFrame {
    let lista = |lado: usize| -> Vec<Series> {
        grupos
            .iter()
            .map(|g| Series::new("".into(), g[lado]))
            .collect()
    };
    let reais = |lado: usize| -> Vec<Series> {
        valores
            .iter()
            .map(|v| Series::new("".into(), v[lado]))
            .collect()
    };
    let nulos = |lado: usize| -> Vec<Series> {
        grupos
            .iter()
            .map(|g| Series::full_null("".into(), g[lado].len(), &DataType::String))
            .collect()
    };
    df![
        coluna(Left, "chave") => chaves,
        coluna(Left, "count_lines") => lista(0),
        coluna(Right, "count_lines") => lista(1),
        VALORES_EFD => reais(0),
        VALORES_NFE => reais(1),
        coluna(Left, "ncm") => nulos(0),
        coluna(Right, "ncm") => nulos(1),
    ]
    .expect("DataFrame de teste")
}

/// Linhas da EFD e do documento de um resultado de `correlacionar_linhas`.
fn colunas_de_linhas(df: &DataFrame) -> PolarsResult<Vec<(u64, u64)>> {
    let efd = df.column(coluna(Left, "count_lines"))?.u64()?;
    let nfe = df.column(coluna(Right, "count_lines"))?.u64()?;
    Ok(efd
        .iter()
        .zip(nfe.iter())
        .filter_map(|(a, b)| a.zip(b))
        .collect())
}

#[test]
/// `cargo test -- --show-output test_get_option_assignments`
fn test_get_option_assignments() -> JoinResult<()> {
    let exemplos = [
        (
            vec![Some(1.4), Some(0.0), Some(23.1), Some(3.5), Some(5.7)],
            vec![1.3, 0.2, 22.1, 4.2, 5.8],
        ),
        (
            vec![Some(1.4), Some(0.0), Some(23.1), None, Some(5.7)],
            vec![1.3, 0.2, 22.1, 4.2, 5.8],
        ),
    ];
    let mut resultados = Vec::new();

    for (indice, (efd, nfe)) in exemplos.iter().enumerate() {
        let efd: Vec<f64> = efd.iter().flatten().copied().collect();
        println!(
            "Example {}:\nvec_efd: {efd:?}\nvec_nfe: {nfe:?}\n",
            indice + 1
        );
        resultados.push(munkres_assignments(&efd, nfe, |_, _| Desempate::default())?);
    }

    assert_eq!(resultados[0], [(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)]);
    assert_eq!(resultados[1], [(0, 0), (1, 1), (2, 2), (3, 4)]);
    Ok(())
}

#[test]
/// `cargo test -- --show-output make_df_correlation_basic`
fn make_df_correlation_basic() -> JoinResult<()> {
    let df = agrupado(
        &["itemA", "itemB"],
        &[[&[1, 3], &[101, 103]], [&[2], &[102]]],
        &[[&[10.0, 30.0], &[10.0, 30.0]], [&[20.0], &[20.0]]],
    );
    let obtido = correlacionar_linhas(&df)?;

    assert_eq!(obtido.height(), 3);
    assert_eq!(colunas_de_linhas(&obtido)?, [(1, 101), (3, 103), (2, 102)]);
    let chaves = Column::new(coluna(Left, "chave").into(), ["itemA", "itemA", "itemB"]);
    assert_eq!(obtido.column(coluna(Left, "chave"))?, &chaves);
    Ok(())
}

/// As atribuições de Munkres viram pares de linhas (EFD, NFe) por chave.
#[test]
fn get_vec_from_assignments_correlaciona_linhas_por_chave() -> JoinResult<()> {
    let df = agrupado(
        &["A", "B"],
        &[[&[1, 2], &[10, 20]], [&[3], &[30]]],
        &[[&[1.0, 2.0], &[1.0, 2.0]], [&[3.0], &[3.0]]],
    );
    let obtido = correlacionar_linhas(&df)?;
    assert_eq!(colunas_de_linhas(&obtido)?, [(1, 10), (2, 20), (3, 30)]);
    Ok(())
}
