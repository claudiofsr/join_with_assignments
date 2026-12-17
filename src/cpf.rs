//! CPF: 9 caracteres seguidos de 2 dígitos verificadores (Módulo 11, pesos 2..=11).

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::{borrow::Borrow, fmt, str::FromStr};

use crate::dv::modulo11;
use crate::{JoinError, JoinResult};

const CPF_LEN: usize = 11;
const CPF_BASE_LEN: usize = 9;

#[inline]
fn is_cpf_separator(b: u8) -> bool {
    matches!(b, b'.' | b'-' | b' ' | b'\t')
}

/// CPF em pilha (`Copy`, 11 bytes ASCII em caixa alta), suportando padrão numérico
/// e extensão preventiva alfanumérica na base (`[0-9A-Z]{9}[0-9]{2}`).
#[derive(Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Cpf([u8; CPF_LEN]);

impl Cpf {
    /// Normaliza separadores e caixa alta para CPF de 11 caracteres
    /// (`9` alfanuméricos + `2` dígitos), sem exigir DV matematicamente válido.
    pub fn new(valor: &str) -> Option<Self> {
        if valor.trim().is_empty() {
            return None;
        }
        let mut buf = [0u8; CPF_LEN];
        let mut len = 0usize;
        for b in valor.bytes() {
            if is_cpf_separator(b) {
                continue;
            }
            if len == CPF_LEN {
                return None;
            }
            let norm = if len < CPF_BASE_LEN {
                if b.is_ascii_alphanumeric() {
                    b.to_ascii_uppercase()
                } else {
                    return None;
                }
            } else if b.is_ascii_digit() {
                b
            } else {
                return None;
            };
            buf[len] = norm;
            len += 1;
        }
        (len == CPF_LEN).then_some(Self(buf))
    }

    /// Constrói `Cpf` exigindo formato estrutural e dígitos verificadores válidos.
    pub fn parse_valido(valor: &str) -> JoinResult<Self> {
        let cpf = Self::new(valor).ok_or_else(|| JoinError::InvalidCpf(valor.to_string()))?;
        if cpf.dv_valido() {
            Ok(cpf)
        } else {
            Err(JoinError::InvalidCpf(valor.to_string()))
        }
    }

    /// Os 11 caracteres limpos em caixa alta.
    #[inline]
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.0).unwrap_or_default()
    }

    /// Dígitos verificadores (posições `9..11`).
    #[inline]
    pub fn dv(&self) -> &str {
        &self.as_str()[9..11]
    }

    /// Formatação padrão `XXX.XXX.XXX-XX`.
    #[inline]
    pub fn formatado(&self) -> String {
        let s = self.as_str();
        format!("{}.{}.{}-{}", &s[..3], &s[3..6], &s[6..9], &s[9..11])
    }

    /// Verifica se não é sequência repetida e se os 2 DVs conferem.
    pub fn dv_valido(&self) -> bool {
        !self.0.windows(2).all(|w| w[0] == w[1])
            && (CPF_BASE_LEN..CPF_LEN).all(|i| self.0[i] == calcular_dv_cpf(&self.0[..i]))
    }
}

/// DV do CPF (Módulo 11, pesos crescentes `2..` da direita para a esquerda, sem ciclo).
pub fn calcular_dv_cpf(base: &[u8]) -> u8 {
    b'0' + modulo11(base, 2u32..) as u8
}

/// Formata 11 caracteres alfanuméricos como `XXX.XXX.XXX-XX`; preserva outro valor.
pub fn formatar_cpf(valor: &str) -> String {
    let trimmed = valor.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let mut buf = [0u8; CPF_LEN];
    let mut len = 0usize;
    for b in trimmed.bytes() {
        if is_cpf_separator(b) {
            continue;
        }
        if len == CPF_LEN || !b.is_ascii_alphanumeric() {
            return trimmed.to_string();
        }
        buf[len] = b.to_ascii_uppercase();
        len += 1;
    }
    if len != CPF_LEN {
        return trimmed.to_string();
    }
    let s = std::str::from_utf8(&buf).unwrap_or(trimmed);
    format!("{}.{}.{}-{}", &s[..3], &s[3..6], &s[6..9], &s[9..11])
}

impl AsRef<str> for Cpf {
    #[inline]
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Borrow<str> for Cpf {
    #[inline]
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl FromStr for Cpf {
    type Err = JoinError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s).ok_or_else(|| JoinError::InvalidCpf(s.to_string()))
    }
}

impl fmt::Display for Cpf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Debug for Cpf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Cpf({})", self.formatado())
    }
}

impl Serialize for Cpf {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Cpf {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct CpfVisitor;
        impl de::Visitor<'_> for CpfVisitor {
            type Value = Cpf;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("CPF de 11 caracteres")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Cpf::new(v).ok_or_else(|| E::custom(format!("CPF invalido: {v}")))
            }
        }
        deserializer.deserialize_str(CpfVisitor)
    }
}

#[cfg(test)]
mod tests_cpf {
    use super::*;

    #[test]
    fn cpf_numerico_e_alfanumerico_valido() {
        let num = Cpf::parse_valido("123.456.789-09").unwrap();
        assert_eq!(num.as_str(), "12345678909");
        assert_eq!(num.dv(), "09");
        assert_eq!(num.formatado(), "123.456.789-09");

        let base = b"12A45678B";
        let dv1 = calcular_dv_cpf(base);
        let mut com_dv1 = base.to_vec();
        com_dv1.push(dv1);
        let dv2 = calcular_dv_cpf(&com_dv1);
        let raw_alnum = format!("12A45678B{}{}", dv1 as char, dv2 as char);
        let alnum = Cpf::parse_valido(&raw_alnum).unwrap();
        assert_eq!(
            alnum.formatado(),
            format!("12A.456.78B-{}{}", dv1 as char, dv2 as char)
        );
    }

    #[test]
    fn cpf_rejeita_dv_incorreto_e_repetido() {
        assert!(Cpf::parse_valido("00000000000").is_err());
        assert!(Cpf::parse_valido("111.111.111-11").is_err());
        assert!(Cpf::parse_valido("123.456.789-00").is_err());
        assert!(Cpf::new("123").is_none());
        assert_eq!(formatar_cpf("12a34567b89"), "12A.345.67B-89");
        assert_eq!(formatar_cpf("999"), "999");
    }

    #[test]
    fn cpf_serde_roundtrip() {
        let c = Cpf::parse_valido("12345678909").unwrap();
        let json = serde_json::to_string(&c).unwrap();
        assert_eq!(json, r#""12345678909""#);
        let back: Cpf = serde_json::from_str(&json).unwrap();
        assert_eq!(back, c);
    }
}
