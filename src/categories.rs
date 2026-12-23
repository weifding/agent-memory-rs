//! 标准分类（category）——表示「这条记忆是什么类型的信息」。
//!
//! category 是自由文本时，一天就能长出几十个临时分类（中英文混杂、同义词、单条一类），
//! 统计和治理都无从下手（2026-12-22 生产库里是 79 个）。所以写入时只接受这里列出的标准分类：
//!
//! - 没传 → `uncategorized`
//! - 命中别名表 → 归入对应的标准分类
//! - 其它 → `uncategorized`
//!
//! 后两种都会在返回里带 warning，告诉调用方实际落的是什么、合法的有哪些。
//! 归属（属于哪个项目、谁负责）不走 category，用 namespace 和 project / owner / scope 字段表达。

/// 系统兜底分类：没传 category，或传了既不标准也不在别名表里的值
pub const UNCATEGORIZED: &str = "uncategorized";

pub struct StandardCategory {
    pub name: &'static str,
    pub description: &'static str,
}

/// 标准分类。顺序即工具描述里的展示顺序。
pub const STANDARD_CATEGORIES: &[StandardCategory] = &[
    StandardCategory {
        name: "project",
        description: "项目/系统的档案与现状：是什么、部署在哪、做到哪一步、关键设计",
    },
    StandardCategory {
        name: "security",
        description: "安全检查、漏洞与 CVE、账号权限处置、加固",
    },
    StandardCategory {
        name: "asset",
        description: "资产台账：服务器/设备/服务的硬件、地址、端口、软件版本",
    },
    StandardCategory {
        name: "reference",
        description: "可复用的参考资料与做法：方案、流程、口径、外部信息",
    },
    StandardCategory {
        name: "protocol",
        description: "约定与规则：要求长期执行的流程、协作规则、收尾规范",
    },
    StandardCategory {
        name: "change",
        description: "变更记录：某次部署、修复、配置改动的做法与结果",
    },
    StandardCategory {
        name: "bugfix",
        description: "缺陷修复：现象、根因、修法与验证结果",
    },
    StandardCategory {
        name: "feature",
        description: "新功能：需求、设计、实现与测试状态",
    },
    StandardCategory {
        name: "todo",
        description: "待办、遗留问题、后续跟进事项",
    },
    StandardCategory {
        name: "ops",
        description: "运维操作与排查过程：巡检、流量/日志核查、故障定位",
    },
    StandardCategory {
        name: "report",
        description: "工作报告、进展汇总、阶段性成果",
    },
    StandardCategory {
        name: "daily-summary",
        description: "按日自动汇总（日报）",
    },
    StandardCategory {
        name: "meeting-minutes",
        description: "会议/录音纪要（work-asr 纪要流水线写入）",
    },
];

/// 标准分类名，斜杠分隔。给工具描述和 warning 用，与 [`STANDARD_CATEGORIES`] 保持一致（有单测）。
pub const STANDARD_NAMES: &str = "project/security/asset/reference/protocol/change/bugfix/feature/todo/ops/report/daily-summary/meeting-minutes";

/// 历史分类名 → 标准分类。只收含义没有歧义的；
/// 拿不准的（fact / 项目状态 …）不映射，落到 uncategorized 并提示调用方改用标准分类。
const ALIASES: &[(&str, &str)] = &[
    ("待办", "todo"),
    ("安全待办", "todo"),
    ("运维待办", "todo"),
    ("遗留问题", "todo"),
    ("安全", "security"),
    ("安全审计", "security"),
    ("security-audit", "security"),
    ("资产", "asset"),
    ("资产清单", "asset"),
    ("inventory", "asset"),
    ("服务器档案", "asset"),
    ("参考", "reference"),
    ("参考资料", "reference"),
    ("变更", "change"),
    ("变更记录", "change"),
    ("changelog", "change"),
    ("deployment", "change"),
    ("部署", "change"),
    ("部署状态", "change"),
    ("运维", "ops"),
    ("系统运维", "ops"),
    ("运维排障", "ops"),
    ("报告", "report"),
    ("会议纪要", "report"),
    ("日报", "daily-summary"),
];

/// 一次分类归一化的结果：实际落的分类 + 给调用方的提示（正常路径没有提示）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CategoryDecision {
    pub category: String,
    pub warning: Option<String>,
}

pub fn is_standard(name: &str) -> bool {
    STANDARD_CATEGORIES.iter().any(|c| c.name == name)
}

/// 别名表（历史分类名 → 标准分类），给 list_categories 展示「哪些名字写入时会被自动归并」
pub fn aliases() -> &'static [(&'static str, &'static str)] {
    ALIASES
}

/// 某个分类名是不是别名；是则返回它会被归入的标准分类
pub fn alias_target(name: &str) -> Option<&'static str> {
    ALIASES
        .iter()
        .find(|(a, _)| a.eq_ignore_ascii_case(name))
        .map(|(_, target)| *target)
}

/// 「名称=说明」列表，给工具描述用
pub fn described_text() -> String {
    STANDARD_CATEGORIES
        .iter()
        .map(|c| format!("{}={}", c.name, c.description))
        .collect::<Vec<_>>()
        .join("；")
}

fn uncategorized_warning(reason: String) -> CategoryDecision {
    CategoryDecision {
        category: UNCATEGORIZED.to_string(),
        warning: Some(format!(
            "{reason}，已归入 {UNCATEGORIZED}。标准分类：{STANDARD_NAMES}（见 list_categories）"
        )),
    }
}

/// 把调用方传来的 category 归一成标准分类。
pub fn normalize(input: Option<&str>) -> CategoryDecision {
    let Some(raw) = input.map(str::trim).filter(|s| !s.is_empty()) else {
        return uncategorized_warning("未传 category".to_string());
    };
    if let Some(c) = STANDARD_CATEGORIES.iter().find(|c| c.name.eq_ignore_ascii_case(raw)) {
        return CategoryDecision { category: c.name.to_string(), warning: None };
    }
    if raw.eq_ignore_ascii_case(UNCATEGORIZED) {
        return CategoryDecision { category: UNCATEGORIZED.to_string(), warning: None };
    }
    if let Some((_, target)) = ALIASES.iter().find(|(a, _)| a.eq_ignore_ascii_case(raw)) {
        return CategoryDecision {
            category: target.to_string(),
            warning: Some(format!(
                "category「{raw}」不是标准分类，已按别名归入 {target}。标准分类：{STANDARD_NAMES}"
            )),
        };
    }
    uncategorized_warning(format!("category「{raw}」不是标准分类"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_text_matches_category_table() {
        let names: Vec<&str> = STANDARD_CATEGORIES.iter().map(|c| c.name).collect();
        assert_eq!(names.join("/"), STANDARD_NAMES);
        // 名字唯一，且都不与兜底分类撞名
        let mut sorted = names.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), names.len());
        assert!(!names.contains(&UNCATEGORIZED));
    }

    #[test]
    fn aliases_only_point_at_standard_categories() {
        for (alias, target) in ALIASES {
            assert!(is_standard(target), "别名 {alias} 指向了非标准分类 {target}");
            assert!(!is_standard(alias), "别名 {alias} 不应同时是标准分类");
        }
    }

    #[test]
    fn normalize_accepts_standard_case_insensitively() {
        assert_eq!(normalize(Some("project")), CategoryDecision { category: "project".into(), warning: None });
        assert_eq!(normalize(Some("  Todo ")).category, "todo");
        assert_eq!(normalize(Some("uncategorized")).warning, None);
        // 2026-12-22 按负责人要求加入的三个：原样落库、不带 warning
        for name in ["bugfix", "BugFix", "feature", "protocol"] {
            let d = normalize(Some(name));
            assert_eq!(d.category, name.to_ascii_lowercase(), "{name}");
            assert!(d.warning.is_none(), "{name}");
        }
    }

    #[test]
    fn normalize_maps_aliases_and_warns() {
        let d = normalize(Some("运维待办"));
        assert_eq!(d.category, "todo");
        assert!(d.warning.as_deref().unwrap().contains("运维待办"));

        let d = normalize(Some("Security-Audit"));
        assert_eq!(d.category, "security");
    }

    #[test]
    fn normalize_falls_back_to_uncategorized() {
        for input in [None, Some(""), Some("   ")] {
            let d = normalize(input);
            assert_eq!(d.category, UNCATEGORIZED);
            assert!(d.warning.as_deref().unwrap().contains("未传 category"));
        }
        // 含义有歧义的历史分类不做映射
        for input in ["fact", "finding", "项目状态", "test"] {
            let d = normalize(Some(input));
            assert_eq!(d.category, UNCATEGORIZED, "{input}");
            let warning = d.warning.unwrap();
            assert!(warning.contains(input) && warning.contains(STANDARD_NAMES), "{warning}");
        }
    }
}
