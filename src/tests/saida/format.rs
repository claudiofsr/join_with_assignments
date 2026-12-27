use super::*;

#[test]
fn mascaras_numericas_derivam_geometria() {
    assert_eq!(
        FormatKey::Value.coluna_format(),
        ColumnFormat::Number {
            casas: 2,
            milhar: true
        }
    );
    assert_eq!(
        FormatKey::Aliquota.coluna_format(),
        ColumnFormat::Number {
            casas: 4,
            milhar: false
        }
    );
}

#[test]
fn registro_cobre_todas_as_combinacoes() {
    let registry = FormatRegistry::new(COLOR_SALDO_GREEN);
    for &(chave, _, _) in FormatKey::regras() {
        for (estilo, _) in RowStyle::styles_with_colors(COLOR_SALDO_GREEN) {
            assert!(
                registry.get_format(chave, estilo).is_some(),
                "{chave:?} {estilo:?}"
            );
        }
    }
}
