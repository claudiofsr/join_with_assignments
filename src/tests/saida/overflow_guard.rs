use super::*;

#[test]
fn classifica_campos_sem_alocar() {
    assert_eq!(FieldKind::de(&AnyValue::Null), FieldKind::Empty);
    assert_eq!(FieldKind::de(&AnyValue::String("")), FieldKind::Empty);
    assert_eq!(FieldKind::de(&AnyValue::String("   ")), FieldKind::Empty);
    assert_eq!(
        FieldKind::de(&AnyValue::String("NFe")),
        FieldKind::NonEmptyText
    );
    assert_eq!(FieldKind::de(&AnyValue::Int64(10)), FieldKind::Other);
    assert_eq!(FieldKind::de(&AnyValue::Boolean(true)), FieldKind::Other);
}

#[test]
fn injeta_espaco_apenas_a_direita_de_texto_nao_vazio() {
    let mut guard = OverflowGuard::new();
    // Coluna 0: texto longo (nunca bloqueia a si mesma).
    assert!(!guard.bloquear(false, FieldKind::NonEmptyText));
    // Vizinha vazia: bloqueia.
    assert!(guard.bloquear(true, FieldKind::Empty));
    // O espaço injetado não propaga o bloqueio em cadeia.
    assert!(!guard.bloquear(true, FieldKind::Empty));
    assert!(!guard.bloquear(true, FieldKind::NonEmptyText));
    // Número quebra a cadeia: a vazia seguinte não bloqueia.
    assert!(!guard.bloquear(true, FieldKind::Other));
    assert!(!guard.bloquear(true, FieldKind::Empty));
}

#[test]
fn esquerda_nao_textual_nunca_bloqueia() {
    let mut guard = OverflowGuard::new();
    assert!(!guard.bloquear(false, FieldKind::NonEmptyText));
    assert!(!guard.bloquear(false, FieldKind::Empty));
}
