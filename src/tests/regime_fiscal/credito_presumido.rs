use super::*;

#[test]
fn test_leite_mais_leite_saudavel() {
    // NCMs iniciados em 0 perdem o zero à esquerda e resultam em 7 dígitos
    assert!(base_legal_de_credito_presumido(4011010, "Leite In Natura").is_some());
    assert!(base_legal_de_credito_presumido(4011010, "Leite Cru").is_some());
    assert!(base_legal_de_credito_presumido(4011010, "Leite UHT").is_none());
}

#[test]
fn test_animais_vivos_bovinos_e_ovinos() {
    assert!(base_legal_de_credito_presumido(1022110, "").is_some()); // Bovinos (7 dígitos)
    assert!(base_legal_de_credito_presumido(1041011, "").is_some()); // Ovinos (7 dígitos)
}

#[test]
fn test_animais_vivos_suinos_e_aves() {
    assert!(base_legal_de_credito_presumido(1031000, "").is_some()); // Suínos (7 dígitos)
    assert!(base_legal_de_credito_presumido(1051110, "").is_some()); // Aves (7 dígitos)
}

#[test]
fn test_nao_credito_presumido() {
    assert!(base_legal_de_credito_presumido(3029000, "").is_none());
    assert!(base_legal_de_credito_presumido(31021010, "").is_none());
}
