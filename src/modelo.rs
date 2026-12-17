//! # Catálogo Oficial de Modelos de Documentos Fiscais (Tabela 4.1.1 SPED / DF-e)
//!
//! Classifica códigos de modelos fiscais (posições `20..22` da chave de 44 caracteres e
//! códigos `mod`/`tpDoc` de documentos referenciados), preservando códigos atípicos em
//! [`ModeloDoc::Outro`] sem inventar valores nem misturar categorias.

use serde::{Deserialize, Serialize, Serializer};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

/// Modelo oficial de documento fiscal eletrônico ou convencional.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ModeloDoc {
    /// 01 - Nota Fiscal (modelo 1 / 1A)
    #[serde(rename = "01")]
    NotaFiscal01,
    /// 1B - Nota Fiscal Avulsa
    #[serde(rename = "1B")]
    NotaFiscalAvulsa1B,
    /// 02 - Nota Fiscal de Venda a Consumidor
    #[serde(rename = "02")]
    NotaConsumidor02,
    /// 2D - Cupom Fiscal emitido por ECF
    #[serde(rename = "2D")]
    CupomFiscal2D,
    /// 2E - Bilhete de Passagem emitido por ECF
    #[serde(rename = "2E")]
    BilhetePassagemEcf2E,
    /// 04 - Nota Fiscal de Produtor
    #[serde(rename = "04")]
    NotaProdutor04,
    /// 06 - Nota Fiscal / Conta de Energia Elétrica
    #[serde(rename = "06")]
    EnergiaEletrica06,
    /// 07 - Nota Fiscal de Serviço de Transporte
    #[serde(rename = "07")]
    ServicoTransporte07,
    /// 08 - Conhecimento de Transporte Rodoviário de Cargas (CTRC)
    #[serde(rename = "08")]
    Ctrc08,
    /// 8B - Conhecimento de Transporte de Cargas Avulso
    #[serde(rename = "8B")]
    CtrcAvulso8B,
    /// 09 - Conhecimento de Transporte Aquaviário de Cargas (CTAC)
    #[serde(rename = "09")]
    Ctac09,
    /// 10 - Conhecimento Aéreo
    #[serde(rename = "10")]
    ConhecimentoAereo10,
    /// 11 - Conhecimento de Transporte Ferroviário de Cargas (CTFC)
    #[serde(rename = "11")]
    Ctfc11,
    /// 21 - Nota Fiscal de Serviço de Comunicação
    #[serde(rename = "21")]
    Comunicacao21,
    /// 22 - Nota Fiscal de Serviço de Telecomunicação
    #[serde(rename = "22")]
    Telecomunicacao22,
    /// 26 - Conhecimento de Transporte Multimodal de Cargas (CTMC)
    #[serde(rename = "26")]
    Ctmc26,
    /// 27 - Nota Fiscal de Serviço de Transporte Ferroviário (NFFT)
    #[serde(rename = "27")]
    Nfft27,
    /// 28 - Nota Fiscal / Conta de Fornecimento de Gás Canalizado
    #[serde(rename = "28")]
    GasCanalizado28,
    /// 29 - Nota Fiscal / Conta de Fornecimento de Água Canalizada
    #[serde(rename = "29")]
    AguaCanalizada29,
    /// 55 - Nota Fiscal Eletrônica (NF-e)
    #[serde(rename = "55")]
    Nfe55,
    /// 57 - Conhecimento de Transporte Eletrônico (CT-e / CT-e Simplificado)
    #[serde(rename = "57")]
    Cte57,
    /// 58 - Manifesto Eletrônico de Documentos Fiscais (MDF-e)
    #[serde(rename = "58")]
    Mdfe58,
    /// 59 - Cupom Fiscal Eletrônico (CF-e-SAT)
    #[serde(rename = "59")]
    CfeSat59,
    /// 60 - Cupom Fiscal Eletrônico (CF-e-ECF)
    #[serde(rename = "60")]
    CfeEcf60,
    /// 62 - Nota Fiscal Fatura de Serviços de Comunicação Eletrônica (NFCom)
    #[serde(rename = "62")]
    Nfcom62,
    /// 63 - Bilhete de Passagem Eletrônico (BP-e)
    #[serde(rename = "63")]
    Bpe63,
    /// 64 - Guia de Transporte de Valores Eletrônica (GTV-e)
    #[serde(rename = "64")]
    Gtve64,
    /// 65 - Nota Fiscal de Consumidor Eletrônica (NFC-e)
    #[serde(rename = "65")]
    Nfce65,
    /// 66 - Nota Fiscal de Energia Elétrica Eletrônica (NF3e)
    #[serde(rename = "66")]
    Nf3e66,
    /// 67 - Conhecimento de Transporte Eletrônico para Outros Serviços (CT-e OS)
    #[serde(rename = "67")]
    CteOs67,
    /// 75 - Nota Fiscal de Água e Saneamento Eletrônica (NFAg)
    #[serde(rename = "75")]
    Nfag75,
    /// 76 - Nota Fiscal Eletrônica do Gás (NFGas)
    #[serde(rename = "76")]
    Nfgas76,
    /// 77 - Nota Fiscal Eletrônica de Alienação de Bens Imóveis (NF-e ABI)
    #[serde(rename = "77")]
    NfeAbi77,
    /// 99 - Declaração de Conteúdo Eletrônica (DC-e) / Outros documentos fiscais
    #[serde(rename = "99")]
    Dce99,
    /// Código atípico ou não catalogado (preservado sem distorção)
    Outro(String),
}

impl ModeloDoc {
    /// Normaliza um código de modelo (`"1"` -> `"01"`, `"8b"` -> `"8B"`); `None` se vazio.
    pub fn normalize_code(raw: &str) -> Option<String> {
        let trimmed = raw.trim().to_ascii_uppercase();
        if trimmed.is_empty() {
            return None;
        }
        if trimmed.len() == 1 && trimmed.bytes().all(|b| b.is_ascii_digit()) {
            Some(format!("0{trimmed}"))
        } else {
            Some(trimmed)
        }
    }

    fn from_normalized_code(code: &str) -> Self {
        match code {
            "01" => Self::NotaFiscal01,
            "1B" => Self::NotaFiscalAvulsa1B,
            "02" => Self::NotaConsumidor02,
            "2D" => Self::CupomFiscal2D,
            "2E" => Self::BilhetePassagemEcf2E,
            "04" => Self::NotaProdutor04,
            "06" => Self::EnergiaEletrica06,
            "07" => Self::ServicoTransporte07,
            "08" => Self::Ctrc08,
            "8B" => Self::CtrcAvulso8B,
            "09" => Self::Ctac09,
            "10" => Self::ConhecimentoAereo10,
            "11" => Self::Ctfc11,
            "21" => Self::Comunicacao21,
            "22" => Self::Telecomunicacao22,
            "26" => Self::Ctmc26,
            "27" => Self::Nfft27,
            "28" => Self::GasCanalizado28,
            "29" => Self::AguaCanalizada29,
            "55" => Self::Nfe55,
            "57" => Self::Cte57,
            "58" => Self::Mdfe58,
            "59" => Self::CfeSat59,
            "60" => Self::CfeEcf60,
            "62" => Self::Nfcom62,
            "63" => Self::Bpe63,
            "64" => Self::Gtve64,
            "65" => Self::Nfce65,
            "66" => Self::Nf3e66,
            "67" => Self::CteOs67,
            "75" => Self::Nfag75,
            "76" => Self::Nfgas76,
            "77" => Self::NfeAbi77,
            "99" => Self::Dce99,
            _ => Self::Outro(code.to_string()),
        }
    }

    /// Constrói [`ModeloDoc`] a partir do código literal do modelo (`mod` / `tpDoc`).
    pub fn from_code(raw: &str) -> Option<Self> {
        Self::normalize_code(raw).map(|code| Self::from_normalized_code(&code))
    }

    /// Constrói [`ModeloDoc`] de forma infalível a partir de 2 bytes ASCII validados.
    pub fn from_bytes(b0: u8, b1: u8) -> Self {
        let bytes = [b0.to_ascii_uppercase(), b1.to_ascii_uppercase()];
        let code = std::str::from_utf8(&bytes).unwrap_or("00");
        Self::from_normalized_code(code)
    }

    /// Extrai o [`ModeloDoc`] de uma chave de acesso de 44 caracteres via [`crate::Chave`].
    pub fn from_chave(chave: &str) -> Option<Self> {
        crate::Chave::from_raw(chave.trim()).map(|c| c.modelo())
    }

    /// Código canônico de 2 caracteres do modelo.
    pub fn code(&self) -> &str {
        match self {
            Self::NotaFiscal01 => "01",
            Self::NotaFiscalAvulsa1B => "1B",
            Self::NotaConsumidor02 => "02",
            Self::CupomFiscal2D => "2D",
            Self::BilhetePassagemEcf2E => "2E",
            Self::NotaProdutor04 => "04",
            Self::EnergiaEletrica06 => "06",
            Self::ServicoTransporte07 => "07",
            Self::Ctrc08 => "08",
            Self::CtrcAvulso8B => "8B",
            Self::Ctac09 => "09",
            Self::ConhecimentoAereo10 => "10",
            Self::Ctfc11 => "11",
            Self::Comunicacao21 => "21",
            Self::Telecomunicacao22 => "22",
            Self::Ctmc26 => "26",
            Self::Nfft27 => "27",
            Self::GasCanalizado28 => "28",
            Self::AguaCanalizada29 => "29",
            Self::Nfe55 => "55",
            Self::Cte57 => "57",
            Self::Mdfe58 => "58",
            Self::CfeSat59 => "59",
            Self::CfeEcf60 => "60",
            Self::Nfcom62 => "62",
            Self::Bpe63 => "63",
            Self::Gtve64 => "64",
            Self::Nfce65 => "65",
            Self::Nf3e66 => "66",
            Self::CteOs67 => "67",
            Self::Nfag75 => "75",
            Self::Nfgas76 => "76",
            Self::NfeAbi77 => "77",
            Self::Dce99 => "99",
            Self::Outro(c) => c.as_str(),
        }
    }

    /// Descrição oficial conforme Tabela 4.1.1 do SPED / DF-e (vazia se atípico).
    pub fn descricao(&self) -> &'static str {
        match self {
            Self::NotaFiscal01 => "Nota Fiscal (Modelo 1/1A)",
            Self::NotaFiscalAvulsa1B => "Nota Fiscal Avulsa",
            Self::NotaConsumidor02 => "Nota Fiscal de Venda a Consumidor",
            Self::CupomFiscal2D => "Cupom Fiscal emitido por ECF",
            Self::BilhetePassagemEcf2E => "Bilhete de Passagem emitido por ECF",
            Self::NotaProdutor04 => "Nota Fiscal de Produtor",
            Self::EnergiaEletrica06 => "Nota Fiscal/Conta de Energia Elétrica",
            Self::ServicoTransporte07 => "Nota Fiscal de Serviço de Transporte",
            Self::Ctrc08 => "Conhecimento de Transporte Rodoviário de Cargas",
            Self::CtrcAvulso8B => "Conhecimento de Transporte de Cargas Avulso",
            Self::Ctac09 => "Conhecimento de Transporte Aquaviário de Cargas",
            Self::ConhecimentoAereo10 => "Conhecimento Aéreo",
            Self::Ctfc11 => "Conhecimento de Transporte Ferroviário de Cargas",
            Self::Comunicacao21 => "Nota Fiscal de Serviço de Comunicação",
            Self::Telecomunicacao22 => "Nota Fiscal de Serviço de Telecomunicação",
            Self::Ctmc26 => "Conhecimento de Transporte Multimodal de Cargas",
            Self::Nfft27 => "Nota Fiscal de Transporte Ferroviário de Cargas",
            Self::GasCanalizado28 => "Nota Fiscal/Conta de Fornecimento de Gás Canalizado",
            Self::AguaCanalizada29 => "Nota Fiscal/Conta de Fornecimento de Água Canalizada",
            Self::Nfe55 => "Nota Fiscal Eletrônica (NF-e)",
            Self::Cte57 => "Conhecimento de Transporte Eletrônico (CT-e)",
            Self::Mdfe58 => "Manifesto Eletrônico de Documentos Fiscais (MDF-e)",
            Self::CfeSat59 => "Cupom Fiscal Eletrônico (CF-e-SAT)",
            Self::CfeEcf60 => "Cupom Fiscal Eletrônico (CF-e-ECF)",
            Self::Nfcom62 => "Nota Fiscal Fatura de Serviços de Comunicação Eletrônica (NFCom)",
            Self::Bpe63 => "Bilhete de Passagem Eletrônico (BP-e)",
            Self::Gtve64 => "Guia de Transporte de Valores Eletrônica (GTV-e)",
            Self::Nfce65 => "Nota Fiscal de Consumidor Eletrônica (NFC-e)",
            Self::Nf3e66 => "Nota Fiscal de Energia Elétrica Eletrônica (NF3e)",
            Self::CteOs67 => "Conhecimento de Transporte Eletrônico para Outros Serviços (CT-e OS)",
            Self::Nfag75 => "Nota Fiscal de Água e Saneamento Eletrônica (NFAg)",
            Self::Nfgas76 => "Nota Fiscal Eletrônica do Gás (NFGas)",
            Self::NfeAbi77 => "Nota Fiscal Eletrônica de Alienação de Bens Imóveis (NF-e ABI)",
            Self::Dce99 => "Declaração de Conteúdo Eletrônica (DC-e) / Outros",
            Self::Outro(_) => "",
        }
    }

    /// Indica se o código representa um DF-e com chave de 44 caracteres.
    pub const fn is_dfe_eletronico(&self) -> bool {
        matches!(
            self,
            Self::Nfe55
                | Self::Cte57
                | Self::Mdfe58
                | Self::CfeSat59
                | Self::CfeEcf60
                | Self::Nfcom62
                | Self::Bpe63
                | Self::Gtve64
                | Self::Nfce65
                | Self::Nf3e66
                | Self::CteOs67
                | Self::Nfag75
                | Self::Nfgas76
                | Self::NfeAbi77
                | Self::Dce99
        )
    }
}

impl fmt::Display for ModeloDoc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

/// Consulta a descrição oficial do código de modelo fiscal (vazia se não catalogado).
pub fn lookup_modelo_desc(codigo: &str) -> &'static str {
    ModeloDoc::from_code(codigo).map_or("", |m| m.descricao())
}

/// Insere uma chave eletrônica (44 caracteres) no mapa estratificado pelo seu [`ModeloDoc`].
pub fn insert_chave_in_model_map(map: &mut BTreeMap<ModeloDoc, BTreeSet<String>>, chave: &str) {
    let trimmed = chave.trim();
    if let Some(modelo) = ModeloDoc::from_chave(trimmed) {
        map.entry(modelo).or_default().insert(trimmed.to_string());
    }
}

/// Insere uma referência convencional/papel no mapa estratificado (`mod` / `tpDoc`).
pub fn insert_doc_in_model_map(
    map: &mut BTreeMap<ModeloDoc, BTreeSet<String>>,
    raw_model: &str,
    identificador: String,
) {
    if identificador.is_empty() {
        return;
    }
    if let Some(modelo) = ModeloDoc::from_code(raw_model) {
        map.entry(modelo).or_default().insert(identificador);
    }
}

/// Mescla todas as referências de `src` para `dst` preservando a estratificação.
pub fn merge_model_maps(
    dst: &mut BTreeMap<ModeloDoc, BTreeSet<String>>,
    src: &BTreeMap<ModeloDoc, BTreeSet<String>>,
) {
    for (modelo, chaves) in src {
        dst.entry(modelo.clone())
            .or_default()
            .extend(chaves.iter().cloned());
    }
}

/// Formata o mapa estratificado de forma determinística (vazio se sem entradas).
pub fn format_model_map(map: &BTreeMap<ModeloDoc, BTreeSet<String>>) -> String {
    if map.is_empty() {
        return String::new();
    }
    let mut out = String::from("[");
    for (idx, (modelo, chaves)) in map.iter().enumerate() {
        if idx > 0 {
            out.push_str(", ");
        }
        out.push('(');
        out.push_str(modelo.code());
        out.push_str(": ");
        for (k_idx, k) in chaves.iter().enumerate() {
            if k_idx > 0 {
                out.push_str(", ");
            }
            out.push_str(k);
        }
        out.push(')');
    }
    out.push(']');
    out
}

/// Serializador Serde para `BTreeMap<ModeloDoc, BTreeSet<String>>` em CSV/XLSX.
pub fn serialize_model_map<S>(
    map: &BTreeMap<ModeloDoc, BTreeSet<String>>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    if map.is_empty() {
        serializer.collect_str(" ")
    } else {
        serializer.collect_str(&format_model_map(map))
    }
}

#[cfg(test)]
mod tests_modelo {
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
        assert!(
            format_model_map(&map).contains("(58: 35260111111111000191580010000000101000000101)")
        );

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
}
