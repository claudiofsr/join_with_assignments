//! Núcleo único do dígito verificador módulo 11 (Deep DRY).
//!
//! Chave de acesso, CNPJ e CPF compartilham a mesma aritmética: valor de cada
//! caractere igual a `ASCII - 48` (dígitos e letras maiúsculas), pesos da direita
//! para a esquerda, resto < 2 => 0, senão 11 - resto. Muda apenas a sequência de
//! pesos, fornecida pelo chamador.

/// Dígito verificador módulo 11 de `base`, com pesos na ordem direita -> esquerda.
pub(crate) fn modulo11(base: &[u8], pesos: impl IntoIterator<Item = u32>) -> u32 {
    let soma: u32 = base
        .iter()
        .rev()
        .zip(pesos)
        .map(|(&b, peso)| u32::from(b.to_ascii_uppercase().saturating_sub(b'0')) * peso)
        .sum();
    let resto = soma % 11;
    if resto < 2 { 0 } else { 11 - resto }
}

#[cfg(test)]
mod tests_dv {
    use super::*;

    #[test]
    fn pesos_crescentes_do_cpf() {
        assert_eq!(modulo11(b"123456789", 2u32..), 0);
        assert_eq!(modulo11(b"1234567890", 2u32..), 9);
    }

    #[test]
    fn pesos_ciclicos_do_cnpj() {
        assert_eq!(modulo11(b"112223330001", (2u32..=9).cycle()), 8);
        assert_eq!(modulo11(b"1122233300018", (2u32..=9).cycle()), 1);
    }

    #[test]
    fn letras_usam_ascii_menos_48() {
        assert_eq!(modulo11(b"A", std::iter::once(2)), 0); // 17 * 2 = 34, resto 1
        assert_eq!(modulo11(b"B", std::iter::once(2)), 8); // 18 * 2 = 36, resto 3
    }
}
