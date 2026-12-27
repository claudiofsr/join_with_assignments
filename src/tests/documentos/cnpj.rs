use super::*;

#[test]
fn cnpj_numerico_e_alfanumerico_valido() {
    let num = Cnpj::parse_valido("11.222.333/0001-81").unwrap();
    assert_eq!(num.as_str(), "11222333000181");
    assert_eq!(num.base(), "11222333");
    assert_eq!(num.base_formatada(), "11.222.333");
    assert_eq!(num.ordem(), "0001");
    assert_eq!(num.dv(), "81");
    assert_eq!(num.formatado(), "11.222.333/0001-81");

    let alnum = Cnpj::parse_valido("12.abc.345/0001-88").unwrap();
    assert_eq!(alnum.as_str(), "12ABC345000188");
    assert_eq!(alnum.formatado(), "12.ABC.345/0001-88");
    assert_eq!(alnum.base_formatada(), "12.ABC.345");
}

#[test]
fn cnpj_rejeita_dv_incorreto_e_repetido() {
    assert!(Cnpj::parse_valido("00000000000000").is_err());
    assert!(Cnpj::parse_valido("11.222.333/0001-80").is_err());
    assert!(Cnpj::parse_valido("12.ABC.345/0001-00").is_err());
    assert!(Cnpj::new("123").is_none());
    assert!(Cnpj::new("12.ABC.345/0001-DE").is_none());
    assert_eq!(formatar_cnpj("12abc3450001de"), "12.ABC.345/0001-DE");
    assert_eq!(formatar_cnpj("123"), "123");
}

#[test]
fn cnpj_serde_roundtrip() {
    let c = Cnpj::parse_valido("12ABC345000188").unwrap();
    let json = serde_json::to_string(&c).unwrap();
    assert_eq!(json, r#""12ABC345000188""#);
    let back: Cnpj = serde_json::from_str(&json).unwrap();
    assert_eq!(back, c);
}
