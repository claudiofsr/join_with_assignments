use super::parse_ncm_to_u64;

#[test]
fn test_ncm_formatado_padrao() {
    assert_eq!(parse_ncm_to_u64("2207.10.90"), Some(22071090));
    assert_eq!(parse_ncm_to_u64("1234-56-78"), Some(12345678));
    assert_eq!(parse_ncm_to_u64("12.34.56.78"), Some(12345678));
}

#[test]
fn test_ncm_com_zeros_a_esquerda() {
    assert_eq!(parse_ncm_to_u64("0302.90.00"), Some(3029000));
    assert_eq!(parse_ncm_to_u64("00012345"), Some(12345));
}

#[test]
fn test_ncm_com_prefixos_ou_textos() {
    assert_eq!(parse_ncm_to_u64("NCM: 12345678"), Some(12345678));
    assert_eq!(
        parse_ncm_to_u64("Produto Cod. 84136019 - Tipo A"),
        Some(84136019)
    );
}

#[test]
fn test_entradas_sem_digitos() {
    assert_eq!(parse_ncm_to_u64("abc"), None);
    assert_eq!(parse_ncm_to_u64(""), None);
    assert_eq!(parse_ncm_to_u64(".-./"), None);
}

#[test]
fn test_digito_unico_e_limites() {
    assert_eq!(parse_ncm_to_u64("0"), Some(0));
    assert_eq!(parse_ncm_to_u64(" 7 "), Some(7));
}
