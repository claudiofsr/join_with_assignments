use super::*;

#[test]
fn catalogo_reconhece_modelos_oficiais_e_atipicos() {
    assert_eq!(ModeloDoc::from_code("1"), Some(ModeloDoc::NotaFiscal01));
    assert_eq!(
        ModeloDoc::from_code("07"),
        Some(ModeloDoc::ServicoTransporte07)
    );
    assert_eq!(
        ModeloDoc::from_code("22"),
        Some(ModeloDoc::Telecomunicacao22)
    );
    assert_eq!(ModeloDoc::from_code("58"), Some(ModeloDoc::Mdfe58));
    assert_eq!(ModeloDoc::from_code("62"), Some(ModeloDoc::Nfcom62));
    assert_eq!(ModeloDoc::from_code("66"), Some(ModeloDoc::Nf3e66));
    assert_eq!(ModeloDoc::from_code("75"), Some(ModeloDoc::Nfag75));
    assert_eq!(ModeloDoc::from_code("76"), Some(ModeloDoc::Nfgas76));
    assert_eq!(ModeloDoc::from_code("99"), Some(ModeloDoc::Dce99));
    assert_eq!(
        ModeloDoc::from_code("35"),
        Some(ModeloDoc::Outro("35".to_string()))
    );
    assert_eq!(lookup_modelo_desc("35"), "");
    assert_eq!(
        lookup_modelo_desc("58"),
        "Manifesto Eletrônico de Documentos Fiscais (MDF-e)"
    );
    assert!(ModeloDoc::Mdfe58.is_dfe_eletronico());
    assert!(!ModeloDoc::Telecomunicacao22.is_dfe_eletronico());
}

#[test]
fn model_map_estratifica_e_roundtrip_serde() {
    let mut map = BTreeMap::new();
    insert_chave_in_model_map(&mut map, "35260111111111000191580010000000101000000101");
    insert_chave_in_model_map(&mut map, "35260111111111000191620010000000201000000202");
    insert_chave_in_model_map(&mut map, "35260111111111000191990010000000301000000303");
    insert_doc_in_model_map(&mut map, "22", "1/900".to_string());
    insert_doc_in_model_map(&mut map, "35", "DOC-35".to_string());
    assert_eq!(map.len(), 5);
    assert_eq!(map[&ModeloDoc::Telecomunicacao22].len(), 1);
    assert_eq!(map[&ModeloDoc::Outro("35".to_string())].len(), 1);
    assert_eq!(map[&ModeloDoc::Mdfe58].len(), 1);
    assert_eq!(map[&ModeloDoc::Nfcom62].len(), 1);
    assert_eq!(map[&ModeloDoc::Dce99].len(), 1);
    assert!(format_model_map(&BTreeMap::new()).is_empty());
    assert!(format_model_map(&map).contains("(58: 35260111111111000191580010000000101000000101)"));

    // Roundtrip serde (postcard ausente): Vec de pares preserva chaves Outro.
    let pares: Vec<(&ModeloDoc, &BTreeSet<String>)> = map.iter().collect();
    let json = serde_json::to_string(&pares).unwrap();
    let back: Vec<(ModeloDoc, BTreeSet<String>)> = serde_json::from_str(&json).unwrap();
    let back: BTreeMap<ModeloDoc, BTreeSet<String>> = back.into_iter().collect();
    assert_eq!(back, map);

    let json = serde_json::to_string(&ModeloDoc::Cte57).unwrap();
    assert_eq!(json, r#""57""#);
    let parsed: ModeloDoc = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed, ModeloDoc::Cte57);
}
