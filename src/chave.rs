//! Chave de acesso de documento fiscal eletrônico (NF-e modelo 55, CT-e modelo 57).
//!
//! Layout de 44 posições:
//! cUF(2) AAMM(4) CNPJ(14) modelo(2) série(3) número(9) tpEmis(1) código(8) DV(1).
//!
//! O CNPJ do emitente é alfanumérico: 12 caracteres (0-9, A-Z) + 2 dígitos
//! verificadores numéricos. O DV da chave usa módulo 11 com pesos 2 a 9 e valor
//! de cada caractere igual a ASCII - 48 (dígitos e letras), conforme a NT da
//! NF-e para o CNPJ alfanumérico. A chave é sempre texto puro: nunca recebe
//! aspas ou apóstrofos.

use serde::{Deserialize, Serialize};
use std::fmt;

use crate::{JoinError, JoinResult};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct Chave(String);

impl Chave {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn digitos(&self, ini: usize, fim: usize) -> u64 {
        self.0.as_bytes()[ini..fim]
            .iter()
            .fold(0, |acc, b| acc * 10 + u64::from(b - b'0'))
    }

    /// Código numérico da UF do emitente.
    pub fn cuf(&self) -> u32 {
        self.digitos(0, 2) as u32
    }

    /// Sigla da UF do emitente, se o código for válido.
    pub fn uf(&self) -> Option<&'static str> {
        Some(match self.cuf() {
            11 => "RO",
            12 => "AC",
            13 => "AM",
            14 => "RR",
            15 => "PA",
            16 => "AP",
            17 => "TO",
            21 => "MA",
            22 => "PI",
            23 => "CE",
            24 => "RN",
            25 => "PB",
            26 => "PE",
            27 => "AL",
            28 => "SE",
            29 => "BA",
            31 => "MG",
            32 => "ES",
            33 => "RJ",
            35 => "SP",
            41 => "PR",
            42 => "SC",
            43 => "RS",
            50 => "MS",
            51 => "MT",
            52 => "GO",
            53 => "DF",
            _ => return None,
        })
    }

    /// Ano e mês da emissão (AAMM).
    pub fn aamm(&self) -> &str {
        &self.0[2..6]
    }

    pub fn ano(&self) -> u32 {
        2000 + self.digitos(2, 4) as u32
    }

    pub fn mes(&self) -> u32 {
        self.digitos(4, 6) as u32
    }

    /// CNPJ do emitente (14 caracteres alfanuméricos).
    pub fn cnpj(&self) -> &str {
        &self.0[6..20]
    }

    /// Base do CNPJ (8 caracteres alfanuméricos).
    pub fn cnpj_base(&self) -> &str {
        &self.0[6..14]
    }

    /// Ordem do estabelecimento (filial).
    pub fn cnpj_filial(&self) -> &str {
        &self.0[14..18]
    }

    /// Dígitos verificadores do CNPJ.
    pub fn cnpj_dv(&self) -> &str {
        &self.0[18..20]
    }

    /// Modelo do documento fiscal (55: NF-e; 57: CT-e).
    pub fn modelo(&self) -> u32 {
        self.digitos(20, 22) as u32
    }

    pub fn is_nfe(&self) -> bool {
        self.modelo() == 55
    }

    pub fn is_cte(&self) -> bool {
        self.modelo() == 57
    }

    pub fn serie(&self) -> u32 {
        self.digitos(22, 25) as u32
    }

    /// Número do documento fiscal.
    pub fn numero(&self) -> u64 {
        self.digitos(25, 34)
    }

    /// Tipo de emissão.
    pub fn tipo_emissao(&self) -> u32 {
        self.digitos(34, 35) as u32
    }

    /// Código numérico que compõe a chave (preserva zeros à esquerda).
    pub fn codigo_numerico(&self) -> &str {
        &self.0[35..43]
    }

    /// Dígito verificador informado.
    pub fn dv(&self) -> u32 {
        self.digitos(43, 44) as u32
    }

    /// Dígito verificador calculado (módulo 11, pesos 2 a 9, valor ASCII - 48).
    pub fn dv_calculado(&self) -> u32 {
        let soma: u32 = self.0.as_bytes()[..43]
            .iter()
            .rev()
            .zip((2..=9).cycle())
            .map(|(b, peso)| u32::from(b - b'0') * peso)
            .sum();
        let resto = soma % 11;
        if resto < 2 { 0 } else { 11 - resto }
    }

    pub fn dv_valido(&self) -> bool {
        self.dv() == self.dv_calculado()
    }
}

impl TryFrom<&str> for Chave {
    type Error = JoinError;

    fn try_from(valor: &str) -> JoinResult<Self> {
        let erro = |motivo: String| JoinError::Other(format!("Chave de acesso inválida: {motivo}"));
        let b = valor.as_bytes();
        if b.len() != 44 {
            return Err(erro(format!("comprimento {} (esperado 44)", b.len())));
        }
        let numerico = |ini: usize, fim: usize| b[ini..fim].iter().all(|c| c.is_ascii_digit());
        let alfanumerico = |ini: usize, fim: usize| {
            b[ini..fim]
                .iter()
                .all(|c| c.is_ascii_digit() || c.is_ascii_uppercase())
        };
        if !numerico(0, 6) || !alfanumerico(6, 18) || !numerico(18, 44) {
            return Err(erro(
                "layout inválido (CNPJ: 12 alfanuméricos maiúsculos + 2 dígitos; demais campos numéricos)".into(),
            ));
        }
        let mes = (b[4] - b'0') * 10 + (b[5] - b'0');
        if !(1..=12).contains(&mes) {
            return Err(erro(format!("mês {mes:02} inválido")));
        }
        Ok(Self(valor.to_owned()))
    }
}

impl TryFrom<String> for Chave {
    type Error = JoinError;

    fn try_from(valor: String) -> JoinResult<Self> {
        Self::try_from(valor.as_str())
    }
}

impl AsRef<str> for Chave {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

/// Exibição pura: sem aspas ou apóstrofos.
impl fmt::Display for Chave {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests_chave {
    use super::*;

    /// DV módulo 11 independente (dados exclusivamente fictícios).
    fn dv_mod11(base43: &str) -> u32 {
        let mut peso = 2;
        let mut soma = 0u32;
        for c in base43.chars().rev() {
            soma += (c as u32 - '0' as u32) * peso;
            peso = if peso == 9 { 2 } else { peso + 1 };
        }
        let resto = soma % 11;
        if resto < 2 { 0 } else { 11 - resto }
    }

    fn chave_ficticia(cnpj: &str, modelo: &str) -> String {
        let base = format!("352401{cnpj}{modelo}001000000001100000001");
        assert_eq!(base.len(), 43);
        format!("{base}{}", dv_mod11(&base))
    }

    #[test]
    fn propriedades_como_metodos() -> JoinResult<()> {
        let bruta = chave_ficticia("11111111000191", "55");
        let chave = Chave::try_from(bruta.as_str())?;
        assert_eq!(chave.cuf(), 35);
        assert_eq!(chave.uf(), Some("SP"));
        assert_eq!(chave.aamm(), "2401");
        assert_eq!(chave.ano(), 2024);
        assert_eq!(chave.mes(), 1);
        assert_eq!(chave.cnpj(), "11111111000191");
        assert_eq!(chave.cnpj_base(), "11111111");
        assert_eq!(chave.cnpj_filial(), "0001");
        assert_eq!(chave.cnpj_dv(), "91");
        assert_eq!(chave.modelo(), 55);
        assert!(chave.is_nfe() && !chave.is_cte());
        assert_eq!(chave.serie(), 1);
        assert_eq!(chave.numero(), 1);
        assert_eq!(chave.tipo_emissao(), 1);
        assert_eq!(chave.codigo_numerico(), "00000001");
        assert!(chave.dv_valido());
        assert_eq!(chave.dv(), chave.dv_calculado());
        Ok(())
    }

    #[test]
    fn cte_modelo_57_e_uf_desconhecida() -> JoinResult<()> {
        let bruta = chave_ficticia("11111111000191", "57");
        let chave = Chave::try_from(bruta.as_str())?;
        assert!(chave.is_cte() && !chave.is_nfe());
        let uf_invalida = format!("99{}", &bruta[2..]);
        let chave = Chave::try_from(uf_invalida.as_str())?;
        assert_eq!(chave.uf(), None);
        Ok(())
    }

    #[test]
    fn cnpj_alfanumerico_e_aceito() -> JoinResult<()> {
        let bruta = chave_ficticia("12ABC345DE3391", "55");
        let chave = Chave::try_from(bruta.as_str())?;
        assert_eq!(chave.cnpj_base(), "12ABC345");
        assert!(chave.dv_valido());
        Ok(())
    }

    #[test]
    fn display_nunca_adiciona_aspas_ou_apostrofos() -> JoinResult<()> {
        let bruta = chave_ficticia("11111111000191", "55");
        let chave = Chave::try_from(bruta.clone())?;
        assert_eq!(chave.to_string(), bruta);
        assert_eq!(format!("{chave}"), bruta);
        assert!(!chave.to_string().contains('"'));
        assert!(!chave.to_string().contains('\''));
        Ok(())
    }

    #[test]
    fn dv_incorreto_e_detectado_sem_rejeitar_a_leitura() -> JoinResult<()> {
        let bruta = chave_ficticia("11111111000191", "55");
        let dv_errado = (bruta.as_bytes()[43] - b'0' + 1) % 10;
        let adulterada = format!("{}{dv_errado}", &bruta[..43]);
        let chave = Chave::try_from(adulterada.as_str())?;
        assert!(!chave.dv_valido());
        Ok(())
    }

    #[test]
    fn estruturas_invalidas_sao_rejeitadas() {
        let bruta = chave_ficticia("11111111000191", "55");
        assert!(Chave::try_from(&bruta[..43]).is_err());
        assert!(Chave::try_from(format!("{bruta}0").as_str()).is_err());
        let minuscula = bruta.replacen('1', "a", 1);
        assert!(Chave::try_from(minuscula.as_str()).is_err());
        for mes in ["00", "13"] {
            let invalida = format!("{}{mes}{}", &bruta[..4], &bruta[6..]);
            assert!(Chave::try_from(invalida.as_str()).is_err(), "mês {mes}");
        }
    }
}
