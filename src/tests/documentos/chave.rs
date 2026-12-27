use super::*;

fn chave_modelo(modelo: &str, doc_14: &str, n: u32) -> Chave {
    let corpo = format!("352607{doc_14}{modelo}{n:021}");
    let dv = calcular_dv(&corpo).unwrap();
    Chave::new(&format!("{corpo}{dv}")).unwrap()
}

#[test]
fn new_ignora_separadores_e_rejeita_quantidade_errada() {
    let nfe = chave_modelo("55", "00000000000100", 1);
    let digitos = nfe.as_str();
    assert_eq!(Chave::new(&format!(" ' {digitos} ' ")), Some(nfe));
    let blocos = digitos
        .as_bytes()
        .chunks(4)
        .map(|c| std::str::from_utf8(c).unwrap())
        .collect::<Vec<_>>()
        .join(" ");
    assert_eq!(Chave::new(&blocos), Some(nfe));
    let tracos = format!("{}-{}-{}", &digitos[..14], &digitos[14..28], &digitos[28..]);
    assert_eq!(Chave::new(&tracos), Some(nfe));
    assert_eq!(Chave::new(&format!("{digitos}, {digitos}")), None);
    assert_eq!(Chave::new(&format!("{digitos}9")), None);
    assert_eq!(Chave::new("12345"), None);
    assert_eq!(Chave::new(&"1".repeat(43)), None);
    assert_eq!(Chave::new(&"a".repeat(44)), None);
}

#[test]
fn from_raw_exige_sequencia_isolada_e_aceita_cnpj_alfanumerico() {
    let nfe = chave_modelo("55", "12ABC345000190", 2);
    assert_eq!(Chave::from_raw(nfe.as_str()), Some(nfe));
    assert_eq!(
        Chave::from_raw(&nfe.as_str().to_ascii_lowercase()),
        Some(nfe)
    );
    assert_eq!(Chave::from_raw(&format!(" {}", nfe.as_str())), None);
    assert_eq!(Chave::from_raw(&"1".repeat(45)), None);
    assert!(nfe.dv_valido());
    assert_eq!(nfe.emitente_doc(), "12ABC345000190");
}

#[test]
fn propriedades_modelo_e_digito_verificador() {
    let nfe = chave_modelo("55", "00000000000100", 3);
    let cte = chave_modelo("57", "00000000000100", 4);
    let mdfe = chave_modelo("58", "00000000000100", 5);
    assert!(nfe.is_nfe() && !nfe.is_cte());
    assert!(cte.is_cte() && !cte.is_nfe());
    assert!(mdfe.is_mdfe());
    assert_eq!(nfe.uf_codigo(), "35");
    assert_eq!(nfe.aamm(), "2607");
    assert_eq!(nfe.modelo(), ModeloDoc::Nfe55);
    assert_eq!(cte.modelo(), ModeloDoc::Cte57);
    assert!(nfe.valida_modelo(&ModeloDoc::Nfe55));
    assert!(!nfe.valida_modelo(&ModeloDoc::Cte57));
    assert!(cte.valida_modelo(&ModeloDoc::Cte57));
    let ultimo = if nfe.as_str().ends_with('0') {
        '1'
    } else {
        '0'
    };
    let invalida = Chave::new(&format!("{}{ultimo}", &nfe.as_str()[..43])).unwrap();
    assert!(!invalida.dv_valido());
    assert!(!invalida.valida_modelo(&ModeloDoc::Nfe55));
}

#[test]
fn display_e_serde_sem_aspas_e_sem_apostrofos() {
    let cte = chave_modelo("57", "12ABC345000190", 5);
    let texto = cte.to_string();
    assert_eq!(texto.len(), 44);
    assert_eq!(texto, cte.as_str());
    let json = serde_json::to_string(&cte).unwrap();
    assert_eq!(json, format!(r#""{texto}""#));
    let back_json: Chave = serde_json::from_str(&json).unwrap();
    assert_eq!(back_json, cte);
}

#[test]
fn visitar_chaves_percorre_lista_e_ignora_ruido() {
    let a = chave_modelo("55", "12ABC345000190", 10);
    let b = chave_modelo("57", "00000000000100", 20);
    let ruido = "9".repeat(45);
    let texto = format!("'{a}', [{b}] {ruido}");
    let mut vistas = Vec::new();
    assert!(!visitar_chaves(&texto, |k| {
        vistas.push(k);
        ControlFlow::Continue(())
    }));
    assert_eq!(vistas, vec![a, b]);
    assert!(!visitar_chaves("12345", |_| ControlFlow::Continue(())));
}

#[test]
fn contem_chave_curto_circuito() {
    let a = chave_modelo("55", "00000000000100", 10);
    let b = chave_modelo("55", "00000000000100", 20);
    let filtro = HashSet::from([a]);
    assert!(contem_chave(&format!("{b}, {a}"), &filtro));
    assert!(!contem_chave(b.as_str(), &filtro));
    let mut chamadas = 0;
    visitar_chaves(&format!("{a}, {b}"), |_| {
        chamadas += 1;
        ControlFlow::Break(())
    });
    assert_eq!(chamadas, 1);
}
