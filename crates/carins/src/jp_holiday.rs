//! 平日か (土日と、日本の国民の祝日を除く)。毎朝の通知 ([`crate::maintenance::new_vehicle_notify`]) が使う。
//!
//! 祝日は「国民の祝日に関する法律」の現行の規則から計算し、外部の API や表は使わない
//! (ohishi-exp/nuxt-dtako-admin の dtako-scraper-relay の `jp-holiday.ts` と同じ規則。直すときは元も見る)。
//!
//! - 日付固定 / 第 n 月曜 / 春分・秋分 (1980〜2099 年の近似式)
//! - 振替休日: 祝日が日曜なら、その後の最初の祝日でない日
//! - 国民の休日: 前後の日がどちらも祝日である平日
//!
//! 年末年始・お盆は祝日ではないので平日のまま。法改正による特例の年は再現しない。

use std::collections::BTreeSet;

use chrono::{Datelike, Days, NaiveDate, Weekday};

fn equinox_day(y: i32, base: f64) -> u32 {
    let n = y - 1980;
    (base + 0.242194 * f64::from(n) - f64::from(n / 4)).floor() as u32
}

/// その年の祝日 (振替休日・国民の休日を含む)
pub fn holidays(y: i32) -> BTreeSet<NaiveDate> {
    let day = |m, d| NaiveDate::from_ymd_opt(y, m, d);
    let monday = |m, n| NaiveDate::from_weekday_of_month_opt(y, m, Weekday::Mon, n);
    let base: BTreeSet<NaiveDate> = [
        day(1, 1),
        monday(1, 2),
        day(2, 11),
        day(2, 23),
        day(3, equinox_day(y, 20.8431)),
        day(4, 29),
        day(5, 3),
        day(5, 4),
        day(5, 5),
        monday(7, 3),
        day(8, 11),
        monday(9, 3),
        day(9, equinox_day(y, 23.2488)),
        monday(10, 2),
        day(11, 3),
        day(11, 23),
    ]
    .into_iter()
    .flatten()
    .collect();
    let mut days = base.clone();
    for d in &base {
        let between = *d + Days::new(1);
        if base.contains(&(*d + Days::new(2))) && between.weekday() != Weekday::Sun {
            days.insert(between);
        }
    }
    for d in days.clone() {
        if d.weekday() == Weekday::Sun {
            let mut next = d + Days::new(1);
            while days.contains(&next) {
                next = next + Days::new(1);
            }
            days.insert(next);
        }
    }
    days
}

pub fn is_weekday(date: NaiveDate) -> bool {
    !matches!(date.weekday(), Weekday::Sat | Weekday::Sun) && !holidays(date.year()).contains(&date)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 内閣府の公表と同じ (2026 年は国民の休日 9/22 と振替休日 5/6、2027 年は振替休日 3/22 が在る)
    #[test]
    fn holidays_match_the_official_calendar() {
        let list = |y| {
            holidays(y)
                .iter()
                .map(|d| d.format("%-m/%-d").to_string())
                .collect::<Vec<_>>()
                .join(" ")
        };
        assert_eq!(
            list(2026),
            "1/1 1/12 2/11 2/23 3/20 4/29 5/3 5/4 5/5 5/6 7/20 8/11 9/21 9/22 9/23 10/12 11/3 11/23"
        );
        assert_eq!(
            list(2027),
            "1/1 1/11 2/11 2/23 3/21 3/22 4/29 5/3 5/4 5/5 7/19 8/11 9/20 9/23 10/11 11/3 11/23"
        );
    }

    #[test]
    fn weekends_and_holidays_are_not_weekdays() {
        let is = |m, d| is_weekday(NaiveDate::from_ymd_opt(2026, m, d).unwrap());
        assert!(is(12, 18)); // 金
        assert!(!is(12, 19)); // 土
        assert!(!is(12, 20)); // 日
        assert!(is(12, 21)); // 月
        assert!(!is(11, 3)); // 文化の日 (火)
        assert!(!is(5, 6)); // 振替休日 (水)
        assert!(is(12, 31)); // 年末は祝日ではない
    }
}
