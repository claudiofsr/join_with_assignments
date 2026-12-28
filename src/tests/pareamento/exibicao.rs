//! Visualização didática e colorida do pareamento (usada somente pelos testes).

use colored::*;
use tabled::{
    builder::Builder,
    settings::{Alignment, Modify, Style, object::Columns},
};

use super::*;

#[path = "passo_a_passo.rs"]
mod passo_a_passo;
use passo_a_passo::{Problema, resolver};

/// Um item simplificado de um dos lados: valor e NCM (vazio se irrelevante).
pub(super) type Item = (f64, &'static str);

/// Item completo para demonstrar os critérios de desempate (`NCM > Descrição`).
#[derive(Clone, Copy)]
pub(super) struct ItemDetalhado {
    pub valor: f64,
    pub ncm: &'static str,
    pub descricao: &'static str,
}

impl From<Item> for ItemDetalhado {
    fn from((valor, ncm): Item) -> Self {
        Self {
            valor,
            ncm,
            descricao: "",
        }
    }
}

/// Os dois lados de um documento e o pareamento escolhido pelo programa.
struct Exemplo<'a> {
    efd: &'a [ItemDetalhado],
    nfe: &'a [ItemDetalhado],
    pares: Vec<(usize, usize)>,
    folga: f64,
}

impl Exemplo<'_> {
    fn desempate(&self, i: usize, j: usize) -> Desempate {
        let (a, b) = (&self.efd[i], &self.nfe[j]);
        Desempate {
            mesmo_ncm: !a.ncm.is_empty() && a.ncm == b.ncm,
            mesma_descricao: !a.descricao.is_empty()
                && a.descricao.eq_ignore_ascii_case(b.descricao),
        }
    }

    fn tem_criterios(&self) -> bool {
        self.efd
            .iter()
            .chain(self.nfe)
            .any(|item| !item.ncm.is_empty() || !item.descricao.is_empty())
    }

    /// Custo dos valores do par, em unidade inteira (sem o desempate).
    fn custo(&self, i: usize, j: usize) -> JoinResult<i64> {
        peso(self.efd[i].valor, self.nfe[j].valor, self.folga)
    }

    fn rotulo(lado: &str, itens: &[ItemDetalhado], indice: usize) -> String {
        let item = itens[indice];
        let mut partes = vec![format!("{lado}[{indice}]"), format!("{:.2}", item.valor)];
        if !item.ncm.is_empty() {
            partes.push(item.ncm.to_string());
        }
        if !item.descricao.is_empty() {
            partes.push(item.descricao.to_string());
        }
        partes.join(" ")
    }

    /// Tabela de entrada (EFD e Documento lado a lado).
    fn imprimir_entradas(&self) {
        let com_criterios = self.tem_criterios();
        let mut cabecalho = vec![
            "Índice".cyan().bold().to_string(),
            "EFD (Valor)".cyan().bold().to_string(),
            "Documento (Valor)".cyan().bold().to_string(),
        ];
        if com_criterios {
            cabecalho.push("Detalhe EFD".cyan().bold().to_string());
            cabecalho.push("Detalhe Doc".cyan().bold().to_string());
        }
        let mut linhas = vec![cabecalho];

        let total = self.efd.len().max(self.nfe.len());
        let detalhe = |item: Option<&ItemDetalhado>| -> String {
            let Some(it) = item else {
                return "-".dimmed().to_string();
            };
            let mut d = Vec::new();
            if !it.ncm.is_empty() {
                d.push(it.ncm.to_string());
            }
            if !it.descricao.is_empty() {
                d.push(it.descricao.to_string());
            }
            if d.is_empty() {
                "-".dimmed().to_string()
            } else {
                d.join(" | ")
            }
        };

        for k in 0..total {
            let v_efd = self
                .efd
                .get(k)
                .map(|x| format!("{:.2}", x.valor))
                .unwrap_or_else(|| "-".dimmed().to_string());
            let v_nfe = self
                .nfe
                .get(k)
                .map(|x| format!("{:.2}", x.valor))
                .unwrap_or_else(|| "-".dimmed().to_string());
            let mut row = vec![format!("[{k}]").cyan().to_string(), v_efd, v_nfe];
            if com_criterios {
                row.push(detalhe(self.efd.get(k)));
                row.push(detalhe(self.nfe.get(k)));
            }
            linhas.push(row);
        }

        imprimir_tabela(linhas);
    }

    /// Matriz EFD (linhas) x Documento (colunas), destacando os pares informados.
    fn imprimir_matriz(&self, destacados: &[(usize, usize)]) -> JoinResult<()> {
        let mut cabecalho = vec!["EFD \\ Doc".cyan().bold().to_string()];
        cabecalho.extend(
            (0..self.nfe.len()).map(|j| Self::rotulo("Doc", self.nfe, j).cyan().bold().to_string()),
        );
        let mut tabela = vec![cabecalho];

        for i in 0..self.efd.len() {
            let mut linha = vec![Self::rotulo("EFD", self.efd, i).cyan().bold().to_string()];
            for j in 0..self.nfe.len() {
                let d = self.desempate(i, j);
                let marca = match (d.mesmo_ncm, d.mesma_descricao) {
                    (true, _) => "*",
                    (false, true) => "~",
                    _ => "",
                };
                let texto = format!("{}{marca}", self.custo(i, j)?);
                linha.push(if destacados.contains(&(i, j)) {
                    format!("[{texto}]").green().bold().to_string()
                } else {
                    texto
                });
            }
            tabela.push(linha);
        }

        imprimir_tabela(tabela);
        Ok(())
    }

    /// Passo 1: explica como os custos são formados.
    fn explicar_custos(&self) -> JoinResult<()> {
        titulo("Passo 1 - Matriz de custos");
        println!("   Cada célula é o custo de parear um item da EFD com um item do Documento.");
        println!(
            "   Sendo d = |valor EFD - valor Doc| e M = maior valor em centavos (folga = {:.2}):",
            self.folga
        );
        println!("      d == 0,00 -> custo = 0      (exato ao centavo)");
        println!("      d > 0,00  -> custo = M + d  (bônus de exatidão + distância em centavos)");
        println!("   '*' mesmo NCM | '~' descrição compatível.\n");

        let (d, custo) = (
            (self.efd[0].valor - self.nfe[0].valor).abs(),
            self.custo(0, 0)?,
        );
        println!(
            "   Exemplo: EFD[0] x Doc[0]: d = |{:.2} - {:.2}| = {d:.2} -> custo {custo}\n",
            self.efd[0].valor, self.nfe[0].valor
        );
        self.imprimir_matriz(&[])
    }

    /// Passo 2: executa o algoritmo narrado e devolve o custo mínimo dos valores.
    fn explicar_algoritmo(&self) -> JoinResult<()> {
        titulo("Passo 2 - Algoritmo Húngaro (Kuhn-Munkres)");
        let invertido = self.efd.len() > self.nfe.len();
        let com_criterios = self.tem_criterios();

        let (linhas, colunas) = (
            self.efd.len().min(self.nfe.len()),
            self.efd.len().max(self.nfe.len()),
        );
        let folga_c = para_centavos(self.folga)?;
        let esc = EscalaMunkres::new(linhas, folga_c);
        let escala = if com_criterios {
            esc.escala_desempate * esc.base_concavo
        } else {
            esc.base_concavo
        };

        let ((lado_linha, itens_linha), (lado_coluna, itens_coluna)) = if invertido {
            (("Doc", self.nfe), ("EFD", self.efd))
        } else {
            (("EFD", self.efd), ("Doc", self.nfe))
        };
        println!("   A lista menor ({lado_linha}, {linhas} itens) ocupa as linhas e cada um");
        println!("   dos seus itens recebe um par entre os {colunas} itens de {lado_coluna}.");
        println!("   Cada linha e cada coluna têm um desconto, que começa em zero:");
        println!("      custo reduzido = custo - desconto da linha - desconto da coluna");
        println!("   Os pares só podem ser formados onde o custo reduzido é zero.");
        println!("   Legenda: [n] em verde = par atual; 0 em amarelo = zero disponível.");
        if com_criterios {
            println!("   Desempate hierárquico: NCM > Descrição (nunca supera R$ 0,01).");
        }

        let mut custos = Vec::with_capacity(linhas);
        for l in 0..linhas {
            let mut custos_da_linha = Vec::with_capacity(colunas);
            for c in 0..colunas {
                let (i, j) = if invertido { (c, l) } else { (l, c) };
                let d = if com_criterios {
                    self.desempate(i, j)
                } else {
                    Desempate::default()
                };
                custos_da_linha.push(esc.peso_total(
                    para_centavos(self.efd[i].valor)?,
                    para_centavos(self.nfe[j].valor)?,
                    d,
                ));
            }
            custos.push(custos_da_linha);
        }

        let problema = Problema {
            linhas: (0..linhas)
                .map(|l| Self::rotulo(lado_linha, itens_linha, l))
                .collect(),
            colunas: (0..colunas)
                .map(|c| Self::rotulo(lado_coluna, itens_coluna, c))
                .collect(),
            custos,
            escala,
        };
        let custo_narrado = resolver(&problema);

        let mut custo_programa = 0;
        for &(i, j) in &self.pares {
            let d = if com_criterios {
                self.desempate(i, j)
            } else {
                Desempate::default()
            };
            custo_programa += esc.peso_total(
                para_centavos(self.efd[i].valor)?,
                para_centavos(self.nfe[j].valor)?,
                d,
            );
        }
        assert_eq!(custo_narrado, custo_programa);

        Ok(())
    }

    /// Passo 3: tabela de pares escolhidos, sobras e matriz destacada.
    fn explicar_solucao(&self) -> JoinResult<()> {
        titulo("Passo 3 - Pareamento adotado pelo programa");
        let com_criterios = self.tem_criterios();
        let mut soma = 0;

        let mut cabecalho = vec![
            "EFD".cyan().bold().to_string(),
            "Valor EFD".cyan().bold().to_string(),
            "Doc".cyan().bold().to_string(),
            "Valor Doc".cyan().bold().to_string(),
            "Diferença".cyan().bold().to_string(),
            "Custo".cyan().bold().to_string(),
        ];
        if com_criterios {
            cabecalho.push("Desempates".cyan().bold().to_string());
        }
        let mut tabela_pares = vec![cabecalho];

        for &(i, j) in &self.pares {
            let (a, b) = (self.efd[i].valor, self.nfe[j].valor);
            let diff = (a - b).abs();
            let custo = self.custo(i, j)?;
            soma += custo;

            let diff_str = format!("{diff:.2}");
            let diff_fmt = if diff < 1e-9 {
                diff_str.green().bold().to_string()
            } else if diff < 1.0 {
                diff_str.yellow().to_string()
            } else {
                diff_str.red().to_string()
            };

            let mut linha = vec![
                format!("EFD[{i}]").cyan().to_string(),
                format!("{a:.2}"),
                format!("Doc[{j}]").cyan().to_string(),
                format!("{b:.2}"),
                diff_fmt,
                custo.to_string(),
            ];

            if com_criterios {
                let d = self.desempate(i, j);
                let mut tags = Vec::new();
                if d.mesmo_ncm {
                    tags.push("NCM".green().to_string());
                } else if !self.efd[i].ncm.is_empty() && !self.nfe[j].ncm.is_empty() {
                    tags.push("NCM≠".red().to_string());
                }
                if d.mesma_descricao {
                    tags.push("Desc".green().to_string());
                }
                if tags.is_empty() {
                    tags.push("-".dimmed().to_string());
                }
                linha.push(tags.join(", "));
            }
            tabela_pares.push(linha);
        }

        imprimir_tabela(tabela_pares);
        println!();

        self.explicar_sobras("EFD", self.efd, self.pares.iter().map(|par| par.0));
        self.explicar_sobras("Doc", self.nfe, self.pares.iter().map(|par| par.1));
        println!(
            "   Custo total dos valores: {}\n",
            soma.to_string().green().bold()
        );

        self.imprimir_matriz(&self.pares)
    }

    /// Lista os itens da lista maior que ficaram sem par.
    fn explicar_sobras(
        &self,
        lado: &str,
        itens: &[ItemDetalhado],
        pareados: impl Iterator<Item = usize>,
    ) {
        let pareados: Vec<usize> = pareados.collect();
        for indice in (0..itens.len()).filter(|i| !pareados.contains(i)) {
            println!(
                "   {} {}",
                Self::rotulo(lado, itens, indice).yellow(),
                "fica sem par".dimmed()
            );
        }
    }
}

/// Pareia itens `(valor, ncm)` e exibe o passo a passo didático.
pub(super) fn parear_e_exibir(efd: &[Item], nfe: &[Item]) -> JoinResult<Vec<(usize, usize)>> {
    let efd_det: Vec<ItemDetalhado> = efd.iter().copied().map(ItemDetalhado::from).collect();
    let nfe_det: Vec<ItemDetalhado> = nfe.iter().copied().map(ItemDetalhado::from).collect();
    parear_detalhado_e_exibir(&efd_det, &nfe_det)
}

/// Pareia itens detalhados (`NCM`, `Nº do Item`, `Descrição`) e exibe o passo a passo didático.
pub(super) fn parear_detalhado_e_exibir(
    efd: &[ItemDetalhado],
    nfe: &[ItemDetalhado],
) -> JoinResult<Vec<(usize, usize)>> {
    let valores =
        |itens: &[ItemDetalhado]| itens.iter().map(|item| item.valor).collect::<Vec<f64>>();
    let mut exemplo = Exemplo {
        efd,
        nfe,
        pares: Vec::new(),
        folga: efd
            .iter()
            .chain(nfe)
            .fold(0.0, |maior: f64, item| maior.max(item.valor.abs())),
    };
    exemplo.pares =
        munkres_assignments(&valores(efd), &valores(nfe), |i, j| exemplo.desempate(i, j))?;

    println!(
        "\n   {} ({} itens) x {} ({} itens)\n",
        "EFD".cyan().bold(),
        efd.len(),
        "Documento".cyan().bold(),
        nfe.len()
    );
    exemplo.imprimir_entradas();

    if exemplo.pares.is_empty() {
        println!("\n   Uma das listas está vazia: não há o que parear.");
    } else {
        exemplo.explicar_custos()?;
        exemplo.explicar_algoritmo()?;
        exemplo.explicar_solucao()?;
    }

    Ok(exemplo.pares)
}

/// Título colorido de uma seção.
fn titulo(texto: &str) {
    println!("\n   {}\n", format!("=== {texto} ===").yellow().bold());
}

/// Desenha uma tabela alinhada, indentada e arredondada no terminal.
fn imprimir_tabela(linhas: Vec<Vec<String>>) {
    let tabela = Builder::from_iter(linhas)
        .build()
        .with(Alignment::right())
        .with(Modify::new(Columns::first()).with(Alignment::left()))
        .with(Style::rounded())
        .to_string();
    for linha in tabela.lines() {
        println!("   {linha}");
    }
}
