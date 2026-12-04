"""Eşik tabanlı karar motoru — saf mantık, hiçbir G/Ç yok.

Bu modül bilerek Kafka'dan, ClickHouse'tan ve TraCI'den habersiz. Tek işi
"şu kavşağın şu anki göstergeleri geldi, plan değişmeli mi?" sorusunu
yanıtlamak. Böylece kuralları simülasyon kurmadan, tek tek test
edebiliyoruz (bkz. test_rules.py).

Kurallar CONTRACT.md §4'ten geliyor, sayılar config.yaml'dan. Burada hiçbir
eşik değeri sabit yazılmaz.

Karar mekanizmasının özeti:

  1. Üç göstergeye bakıp kavşağa bir yoğunluk SEVİYESİ atanır
     (low / medium / high). Seviye geçişleri hysteresis'lidir: yükselmek
     için giriş eşiği, düşmek için daha düşük bir çıkış eşiği kullanılır.
     Tek bir eşik olsaydı gösterge sınırın etrafında gezinirken seviye
     sürekli gidip gelirdi.
  2. Seviye tek başına plan değiştirmez. "high" seviyesinin ARDIŞIK
     belirli sayıda pencere sürmesi gerekir; anlık bir sıçrama plan
     değiştirmeye yetmez.
  3. Her plan değişiminden sonra minimum bir süre kilit vardır. Sinyal
     planını saniyede bir değiştirmek trafiği düzeltmez, bozar.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

# Eşiklerin uygulandığı üç gösterge. Sıra önemli değil, isimler
# config.yaml ve traffic.metrics şemasıyla birebir aynı olmak zorunda.
THRESHOLD_METRICS = (
    "avg_queue_length",
    "avg_waiting_time_s",
    "avg_lane_occupancy_pct",
)

LEVEL_LOW = "low"
LEVEL_MEDIUM = "medium"
LEVEL_HIGH = "high"

PLAN_FIXED = "fixed"
PLAN_MAIN_PRIORITY = "plan_1"
PLAN_SIDE_PRIORITY = "plan_2"

APPROACH_MAIN = "main"
APPROACH_SIDE = "side"


@dataclass
class Decision:
    """Üretilmiş bir plan değişikliği kararı."""

    junction_id: str
    from_plan: str
    target_plan: str
    congestion_level: str
    dominant_approach: str
    reason: str
    sim_time_ms: int


@dataclass
class JunctionState:
    """Tek bir kavşağın karar hafızası.

    Ardışık pencere sayaçları burada tutulur; servis yeniden başlarsa ya da
    yeni bir koşu (run_id) gelirse bu nesne sıfırdan kurulur.
    """

    junction_id: str
    level: str = LEVEL_LOW
    active_plan: str = PLAN_FIXED

    # "high" seviyesinin kaç ardışık penceredir sürdüğü.
    high_streak: int = 0
    # "high" seviyesinden çıkıldıktan sonra kaç ardışık pencere geçtiği.
    relax_streak: int = 0
    # plan_1 <-> plan_2 doğrudan geçiş koşulunun kaç ardışık penceredir
    # sağlandığı. Koşul bir kez bile bozulursa sıfırlanır.
    switch_streak: int = 0

    # Son plan değişikliğinin simülasyon saati. None ise hiç değişmedi,
    # yani minimum bekleme süresi kısıtı yok.
    last_change_sim_ms: Optional[int] = None


@dataclass
class DecisionConfig:
    """config.yaml'daki `decision` bölümünün çözümlenmiş hali."""

    consecutive_windows_to_escalate: int
    consecutive_windows_to_relax: int
    min_plan_hold_sim_s: int
    approach_switch_margin: float
    approach_switch_min_queue_per_lane: float
    thresholds: dict
    enter_rule: str = "any"
    exit_rule: str = "all"
    medium_action: str = "monitor_only"
    # Kavşak bazlı eşik ezmeleri: {"J2": {"high_enter": {...}}}
    thresholds_override: dict = field(default_factory=dict)

    @classmethod
    def from_config(cls, config: dict) -> "DecisionConfig":
        decision = config["decision"]
        overrides = {}
        for junction in config.get("network", {}).get("junctions", []):
            override = junction.get("thresholds_override")
            if override:
                overrides[junction["id"]] = override

        return cls(
            consecutive_windows_to_escalate=int(
                decision["consecutive_windows_to_escalate"]),
            consecutive_windows_to_relax=int(
                decision["consecutive_windows_to_relax"]),
            min_plan_hold_sim_s=int(decision["min_plan_hold_sim_s"]),
            approach_switch_margin=float(decision["approach_switch_margin"]),
            approach_switch_min_queue_per_lane=float(
                decision["approach_switch_min_queue_per_lane"]),
            thresholds=decision["thresholds"],
            enter_rule=decision.get("enter_rule", "any"),
            exit_rule=decision.get("exit_rule", "all"),
            medium_action=decision.get("medium_action", "monitor_only"),
            thresholds_override=overrides,
        )

    def thresholds_for(self, junction_id: str) -> dict:
        """Kavşağa özel eşik varsa onu, yoksa genel eşikleri döndürür.

        Ezme kısmi olabilir: yalnızca `high_enter` ezilmişse diğer üç küme
        genel değerlerden gelir.
        """
        override = self.thresholds_override.get(junction_id)
        if not override:
            return self.thresholds

        merged = {name: dict(values) for name, values in self.thresholds.items()}
        for band, values in override.items():
            merged.setdefault(band, {}).update(values)
        return merged


def _any_at_or_above(metrics: dict, limits: dict) -> bool:
    """enter_rule = "any": üç göstergeden HERHANGİ biri eşiği aşıyor mu?

    Tek bir göstergenin patlaması müdahaleyi hak eder; kuyruk uzunluğu
    normal görünürken bekleme süresinin tavan yapması da bir tıkanmadır.
    """
    return any(
        metrics.get(name) is not None and metrics[name] >= limits[name]
        for name in THRESHOLD_METRICS
    )


def _all_below(metrics: dict, limits: dict) -> bool:
    """exit_rule = "all": üç göstergenin TAMAMI eşiğin altında mı?

    Düşmek için hepsinin birden rahatlaması aranıyor; biri hâlâ kötüyken
    seviyeyi indirmek erken olur. Hysteresis'in asıl kaynağı bu asimetri:
    yükselmek için bir gösterge yeter, düşmek için üçü birden gerekir.
    """
    return all(
        metrics.get(name) is None or metrics[name] < limits[name]
        for name in THRESHOLD_METRICS
    )


def next_level(current_level: str, metrics: dict, thresholds: dict) -> str:
    """Yoğunluk seviyesinin bir sonraki değerini hesaplar.

    Giriş ve çıkış eşikleri farklı olduğu için fonksiyon mevcut seviyeyi de
    girdi olarak alıyor — aynı göstergeler, hangi seviyeden gelindiğine
    göre farklı sonuç verebilir.
    """
    above_high = _any_at_or_above(metrics, thresholds["high_enter"])
    above_medium = _any_at_or_above(metrics, thresholds["medium_enter"])
    below_high_exit = _all_below(metrics, thresholds["high_exit"])
    below_medium_exit = _all_below(metrics, thresholds["medium_exit"])

    if current_level == LEVEL_HIGH:
        if not below_high_exit:
            return LEVEL_HIGH
        # high'dan çıkıldı; doğrudan low'a değil, bir kademe iniyoruz.
        return LEVEL_LOW if below_medium_exit else LEVEL_MEDIUM

    if current_level == LEVEL_MEDIUM:
        if above_high:
            return LEVEL_HIGH
        return LEVEL_LOW if below_medium_exit else LEVEL_MEDIUM

    # current_level == LEVEL_LOW
    if above_high:
        return LEVEL_HIGH
    return LEVEL_MEDIUM if above_medium else LEVEL_LOW


def _hold_elapsed(state: JunctionState, sim_time_ms: int,
                  min_plan_hold_sim_s: int) -> bool:
    """Son plan değişikliğinin üzerinden minimum süre geçti mi?

    Hiç değişiklik yapılmadıysa kısıt yok. Süre simülasyon saatiyle
    ölçülüyor, gerçek saatle değil; simülasyon hızlandırılmış çalıştığı
    için gerçek saniye burada anlamsız olurdu.
    """
    if state.last_change_sim_ms is None:
        return True
    return sim_time_ms - state.last_change_sim_ms >= min_plan_hold_sim_s * 1000


def _dominant_approach(metrics: dict) -> str:
    """Hangi kol daha sıkışık?

    Şerit başına kuyruk karşılaştırılıyor, toplam kuyruk değil. Üç şeritli
    ana yolla tek şeritli yan yolda toplamları kıyaslamak ana yolu her
    zaman haksız biçimde öne çıkarırdı.
    """
    main_queue = metrics.get("main_queue_per_lane", 0.0) or 0.0
    side_queue = metrics.get("side_queue_per_lane", 0.0) or 0.0
    return APPROACH_MAIN if main_queue >= side_queue else APPROACH_SIDE


def _plan_for_approach(approach: str) -> str:
    return PLAN_MAIN_PRIORITY if approach == APPROACH_MAIN else PLAN_SIDE_PRIORITY


def _opposite_approach_dominates(metrics: dict, active_plan: str,
                                 margin: float, floor: float) -> bool:
    """plan_1 <-> plan_2 doğrudan geçişinin sayısal koşulu.

    İki şart birden aranıyor:
      * Karşı kolun şerit başı kuyruğu, mevcut kolunkinin `margin` katını
        aşmalı (varsayılan 1.25, yani %25 fark).
      * Karşı kolun kuyruğu mutlak bir tabanı da aşmalı (varsayılan 2.0).

    İkinci şart olmasaydı, mevcut kolda 0.4 araç varken karşıda 0.6 araç
    olması 1.25 katı sağlar ve plan boş yere değişirdi. Oran küçük
    sayılarda yanıltıcıdır, taban bunu engelliyor.
    """
    main_queue = metrics.get("main_queue_per_lane", 0.0) or 0.0
    side_queue = metrics.get("side_queue_per_lane", 0.0) or 0.0

    if active_plan == PLAN_MAIN_PRIORITY:
        current, opposite = main_queue, side_queue
    else:
        current, opposite = side_queue, main_queue

    return opposite >= current * margin and opposite >= floor


def evaluate(state: JunctionState, metrics: dict,
             config: DecisionConfig) -> Optional[Decision]:
    """Bir pencere metriğini işler, gerekirse karar üretir.

    `state` yerinde güncellenir. Dönüş None ise plan değişmiyor demektir —
    beklenen durum budur, kararlar seyrek olmalıdır.
    """
    junction_id = state.junction_id
    sim_time_ms = int(metrics["window_end_sim_ms"])
    thresholds = config.thresholds_for(junction_id)

    previous_level = state.level
    state.level = next_level(previous_level, metrics, thresholds)

    # --- ardışık pencere sayaçları ---
    if state.level == LEVEL_HIGH:
        state.high_streak += 1
        state.relax_streak = 0
    else:
        state.high_streak = 0
        state.relax_streak += 1

    hold_ok = _hold_elapsed(state, sim_time_ms, config.min_plan_hold_sim_s)

    # --- 1) Yoğunluk geçtiyse sabit plana dön ---
    # Dönüş, yükselme kadar ciddiye alınıyor: yine ardışık pencere ve
    # kilit şartı var. Aksi halde trafik bir an rahatlayınca plan geri
    # döner, hemen ardından tekrar yükselir ve salınım başlar.
    if state.active_plan != PLAN_FIXED:
        if (state.level != LEVEL_HIGH
                and state.relax_streak >= config.consecutive_windows_to_relax
                and hold_ok):
            decision = Decision(
                junction_id=junction_id,
                from_plan=state.active_plan,
                target_plan=PLAN_FIXED,
                congestion_level=state.level,
                dominant_approach=_dominant_approach(metrics),
                reason=(f"below_high_exit_for_"
                        f"{config.consecutive_windows_to_relax}_consecutive_windows"),
                sim_time_ms=sim_time_ms,
            )
            state.active_plan = PLAN_FIXED
            state.last_change_sim_ms = sim_time_ms
            state.switch_streak = 0
            state.relax_streak = 0
            return decision

    # Bu noktadan sonrası yalnızca yüksek yoğunlukta anlamlı.
    # "medium" bilerek hiçbir şey yapmıyor: izleme/uyarı bölgesi, planı
    # değiştirmez, yalnızca dashboard'da görünür.
    if state.level != LEVEL_HIGH:
        state.switch_streak = 0
        return None

    # --- 2) Sabit plandayken ilk müdahale ---
    if state.active_plan == PLAN_FIXED:
        if state.high_streak >= config.consecutive_windows_to_escalate and hold_ok:
            approach = _dominant_approach(metrics)
            target_plan = _plan_for_approach(approach)
            decision = Decision(
                junction_id=junction_id,
                from_plan=state.active_plan,
                target_plan=target_plan,
                congestion_level=state.level,
                dominant_approach=approach,
                reason=(f"high_for_"
                        f"{config.consecutive_windows_to_escalate}_consecutive_windows"),
                sim_time_ms=sim_time_ms,
            )
            state.active_plan = target_plan
            state.last_change_sim_ms = sim_time_ms
            state.high_streak = 0
            state.switch_streak = 0
            return decision
        return None

    # --- 3) Öncelik planındayken karşı kola geçiş ---
    # Yoğunluk sürüyor ama yanlış kola öncelik vermiş olabiliriz.
    if _opposite_approach_dominates(metrics, state.active_plan,
                                    config.approach_switch_margin,
                                    config.approach_switch_min_queue_per_lane):
        state.switch_streak += 1
    else:
        state.switch_streak = 0

    if (state.switch_streak >= config.consecutive_windows_to_escalate
            and hold_ok):
        approach = _dominant_approach(metrics)
        target_plan = _plan_for_approach(approach)
        # Hesap tutarsızsa (seçilen plan zaten aktifse) değişiklik üretme.
        if target_plan == state.active_plan:
            state.switch_streak = 0
            return None

        decision = Decision(
            junction_id=junction_id,
            from_plan=state.active_plan,
            target_plan=target_plan,
            congestion_level=state.level,
            dominant_approach=approach,
            reason="opposite_approach_exceeded_margin_and_floor",
            sim_time_ms=sim_time_ms,
        )
        state.active_plan = target_plan
        state.last_change_sim_ms = sim_time_ms
        state.switch_streak = 0
        state.high_streak = 0
        return decision

    return None
