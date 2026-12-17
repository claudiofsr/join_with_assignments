//! Chave de acesso fiscal: 44 caracteres ASCII em pilha (`Copy`, sem alocação),
//! compatível com CNPJ numérico e alfanumérico (IN RFB nº 2.229/2024).

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::{
    borrow::Borrow, collections::HashSet, error::Error, fmt, ops::ControlFlow, str::FromStr,
};

use crate::dv::modulo11;
use crate::{Cnpj, JoinError, JoinResult, ModeloDoc};

const NUM_CARACTERES: usize = 44;

/// Valida e normaliza um byte na posição `idx` (0..44) da chave de acesso.
///
/// - `0..6` (`cUF + AAMM`): dígito ASCII.
/// - `6..20` (CNPJ/CPF): alfanumérico ASCII, normalizado para maiúscula.
/// - `20..44` (modelo + série + número + tpEmis + cDF + cDV): dígito ASCII.
#[inline]
fn normalize_pos_byte(idx: usize, b: u8) -> Option<u8> {
    if (6..20).contains(&idx) {
        if b.is_ascii_digit() {
            Some(b)
        } else if b.is_ascii_alphabetic() {
            Some(b.to_ascii_uppercase())
        } else {
            None
        }
    } else if b.is_ascii_digit() {
        Some(b)
    } else {
        None
    }
}

#[inline]
fn is_allowed_separator(b: u8) -> bool {
    matches!(
        b,
        b' ' | b'\t' | b'\r' | b'\n' | b'.' | b'-' | b'/' | b'\'' | b'"'
    )
}

/// Chave de acesso de documento fiscal eletrônico (44 caracteres ASCII).
///
/// `Copy`: vive em pilha, sem `String` e sem clones caros. A ordenação é a
/// lexicográfica dos próprios caracteres em caixa alta.
///
/// Não implementa `Default`: uma chave zerada não é documento válido, e o tipo
/// torna esse estado irrepresentável.
#[derive(Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Chave([u8; NUM_CARACTERES]);

impl Chave {
    /// Extrai a chave de `s`, ignorando separadores conhecidos (pontos, traços,
    /// barras, espaços, aspas e apóstrofos) e normalizando letras do CNPJ (`6..20`)
    /// para caixa alta. Retorna `None` se houver caractere inválido ou tamanho != 44.
    #[inline]
    pub fn new(s: &str) -> Option<Self> {
        if s.len() < NUM_CARACTERES {
            return None;
        }
        let mut buf = [0u8; NUM_CARACTERES];
        let mut len = 0usize;
        for b in s.bytes() {
            if is_allowed_separator(b) {
                continue;
            }
            if len == NUM_CARACTERES {
                return None;
            }
            buf[len] = normalize_pos_byte(len, b)?;
            len += 1;
        }
        (len == NUM_CARACTERES).then_some(Self(buf))
    }

    /// Converte sequência já isolada de exatamente 44 caracteres, sem separadores,
    /// aceitando CNPJ numérico ou alfanumérico.
    #[inline]
    pub fn from_raw(s: &str) -> Option<Self> {
        let bytes = s.as_bytes();
        if bytes.len() != NUM_CARACTERES {
            return None;
        }
        let mut buf = [0u8; NUM_CARACTERES];
        for (idx, &b) in bytes.iter().enumerate() {
            buf[idx] = normalize_pos_byte(idx, b)?;
        }
        Some(Self(buf))
    }

    /// Versão falível tipada de [`Self::as_str`].
    #[inline]
    pub fn try_as_str(&self) -> JoinResult<&str> {
        std::str::from_utf8(&self.0).map_err(|_| JoinError::InvalidKey(DVError::FormatoInvalido))
    }

    /// Os 44 caracteres limpos (em caixa alta), sem aspas e sem apóstrofos.
    #[inline]
    pub fn as_str(&self) -> &str {
        self.try_as_str().unwrap_or_default()
    }

    /// Código IBGE da UF emitente (posições 0..2).
    #[inline]
    pub fn uf_codigo(&self) -> &str {
        &self.as_str()[0..2]
    }

    /// Ano e mês de emissão AAMM (posições 2..6).
    #[inline]
    pub fn aamm(&self) -> &str {
        &self.as_str()[2..6]
    }

    /// CNPJ (ou CPF preenchido com zeros) do emitente (posições 6..20).
    #[inline]
    pub fn emitente_doc(&self) -> &str {
        &self.as_str()[6..20]
    }

    /// Extrai o CNPJ tipado do emitente quando estruturalmente compatível.
    #[inline]
    pub fn emitente_cnpj(&self) -> Option<Cnpj> {
        Cnpj::new(self.emitente_doc())
    }

    /// Código textual de 2 dígitos do modelo (posições 20..22).
    #[inline]
    pub fn modelo_str(&self) -> &str {
        &self.as_str()[20..22]
    }

    /// Versão falível tipada de [`Self::modelo`].
    #[inline]
    pub fn try_modelo(&self) -> JoinResult<ModeloDoc> {
        let code = self.modelo_str();
        ModeloDoc::from_code(code).ok_or_else(|| JoinError::InvalidModel(code.to_string()))
    }

    /// Modelo tipado do documento fiscal.
    #[inline]
    pub fn modelo(&self) -> ModeloDoc {
        ModeloDoc::from_bytes(self.0[20], self.0[21])
    }

    /// Série do documento fiscal (posições 22..25).
    #[inline]
    pub fn serie(&self) -> &str {
        &self.as_str()[22..25]
    }

    /// Número do documento fiscal (posições 25..34).
    #[inline]
    pub fn numero(&self) -> &str {
        &self.as_str()[25..34]
    }

    /// Forma de emissão `tpEmis` (posição 34..35).
    #[inline]
    pub fn tp_emis(&self) -> &str {
        &self.as_str()[34..35]
    }

    /// Código numérico aleatório `cNF`/`cCT` (posições 35..43).
    #[inline]
    pub fn codigo_numerico(&self) -> &str {
        &self.as_str()[35..43]
    }

    /// Dígito verificador declarado na posição 44 (`0..=9`).
    #[inline]
    pub fn dv(&self) -> u8 {
        self.0[43] - b'0'
    }

    /// Modelo 55: NF-e.
    #[inline]
    pub fn is_nfe(&self) -> bool {
        self.modelo() == ModeloDoc::Nfe55
    }

    /// Modelo 65: NFC-e.
    #[inline]
    pub fn is_nfce(&self) -> bool {
        self.modelo() == ModeloDoc::Nfce65
    }

    /// Modelo 57: CT-e / CT-e Simplificado.
    #[inline]
    pub fn is_cte(&self) -> bool {
        self.modelo() == ModeloDoc::Cte57
    }

    /// Modelo 64: GTV-e.
    #[inline]
    pub fn is_gtve(&self) -> bool {
        self.modelo() == ModeloDoc::Gtve64
    }

    /// Modelo 67: CT-e OS.
    #[inline]
    pub fn is_cte_os(&self) -> bool {
        self.modelo() == ModeloDoc::CteOs67
    }

    /// Modelo 58: MDF-e.
    #[inline]
    pub fn is_mdfe(&self) -> bool {
        self.modelo() == ModeloDoc::Mdfe58
    }

    /// Dígito verificador (Módulo 11, ASCII - 48) correto.
    #[inline]
    pub fn dv_valido(&self) -> bool {
        validar_chave_acesso(self.as_str()).is_ok()
    }

    /// Modelo esperado e dígito verificador válido.
    #[inline]
    pub fn valida_modelo(&self, modelo: &ModeloDoc) -> bool {
        &self.modelo() == modelo && self.dv_valido()
    }
}

impl AsRef<str> for Chave {
    #[inline]
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Borrow<str> for Chave {
    #[inline]
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl FromStr for Chave {
    type Err = DVError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s.trim()).ok_or(DVError::FormatoInvalido)
    }
}

impl fmt::Display for Chave {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Debug for Chave {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Chave({})", self.as_str())
    }
}

impl Serialize for Chave {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Chave {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ChaveVisitor;
        impl de::Visitor<'_> for ChaveVisitor {
            type Value = Chave;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("chave de acesso fiscal de 44 caracteres")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Chave::from_raw(v)
                    .or_else(|| Chave::new(v))
                    .ok_or_else(|| E::custom(format!("chave fiscal invalida: {v}")))
            }
        }
        deserializer.deserialize_str(ChaveVisitor)
    }
}

/// Erro na validação do dígito verificador.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DVError {
    FormatoInvalido,
    CaractereInvalido,
    DigitoVerificadorIncorreto,
    TamanhoInvalido,
}

impl fmt::Display for DVError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let msg = match self {
            Self::FormatoInvalido => "formato invalido de chave de acesso (esperado 44 caracteres)",
            Self::CaractereInvalido => "caractere invalido na chave de acesso",
            Self::DigitoVerificadorIncorreto => "digito verificador da chave de acesso incorreto",
            Self::TamanhoInvalido => "tamanho invalido para calculo do digito verificador",
        };
        f.write_str(msg)
    }
}

impl Error for DVError {}

/// Calcula o dígito verificador (Módulo 11, pesos cíclicos de 2 a 9) do corpo de
/// 43 caracteres, aplicando a regra oficial (`ASCII - 48`).
pub fn calcular_dv(corpo: &str) -> Result<u32, DVError> {
    let bytes = corpo.as_bytes();
    if bytes.len() != 43 {
        return Err(DVError::TamanhoInvalido);
    }
    let mut norm = [0u8; 43];
    for (idx, &b) in bytes.iter().enumerate() {
        norm[idx] = normalize_pos_byte(idx, b).ok_or(DVError::CaractereInvalido)?;
    }
    Ok(modulo11(&norm, (0u32..).map(|i| (i % 8) + 2)))
}

/// Valida os 44 caracteres (numéricos ou CNPJ alfanumérico) e o dígito verificador.
pub fn validar_chave_acesso(chave: &str) -> Result<(), DVError> {
    let Some(normalizada) = Chave::from_raw(chave) else {
        return Err(DVError::FormatoInvalido);
    };
    let s = normalizada.as_str();
    let Some((corpo, dv_str)) = s.split_at_checked(43) else {
        return Err(DVError::TamanhoInvalido);
    };
    let dv_informado = u32::from(dv_str.as_bytes()[0] - b'0');
    if calcular_dv(corpo)? == dv_informado {
        Ok(())
    } else {
        Err(DVError::DigitoVerificadorIncorreto)
    }
}

/// Percorre cada sequência isolada de exatamente 44 caracteres alfanuméricos em `s`,
/// sem alocação. Retorna `true` se o visitante interromper com `ControlFlow::Break`.
pub fn visitar_chaves(s: &str, mut visitante: impl FnMut(Chave) -> ControlFlow<()>) -> bool {
    if s.len() < NUM_CARACTERES {
        return false;
    }
    let bytes = s.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i].is_ascii_alphanumeric() {
            let inicio = i;
            while i < bytes.len() && bytes[i].is_ascii_alphanumeric() {
                i += 1;
            }
            if i - inicio == NUM_CARACTERES
                && let Some(chave) = s.get(inicio..i).and_then(Chave::from_raw)
                && visitante(chave).is_break()
            {
                return true;
            }
        } else {
            i += 1;
        }
    }
    false
}

/// Alguma chave isolada de `s` pertence ao filtro?
pub fn contem_chave(s: &str, filtro: &HashSet<Chave>) -> bool {
    visitar_chaves(s, |chave| {
        if filtro.contains(&chave) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
}

#[cfg(test)]
mod tests {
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
}
