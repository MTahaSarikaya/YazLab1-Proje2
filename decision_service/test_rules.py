"""Karar motoru testleri — SUMO, Kafka ve ClickHouse olmadan çalışır.

Çalıştırma:
    python -m unittest decision_service.test_rules -v

Buradaki her test, raporda ve sunumda savunacağımız bir kuralın karşılığı.
Sahte veriyle test etmenin sebebi sadece kolaylık değil: gerçek simülasyonda
"tam 2 pencere yüksek kalsın, 3'üncüde düşsün" gibi bir deseni kurmak
neredeyse imkânsızken burada tek satır.
"""

import unittest

from decision_service.rules import (
    DecisionConfig,
    JunctionState,
    PLAN_FIXED,
    PLAN_MAIN_PRIORITY,
    PLAN_SIDE_PRIORITY,
    evaluate,
)

# config.yaml'daki değerlerin birebir aynısı. Testler gerçek ayarlarla
# çalışsın ki eşikler değiştiğinde burada da fark edelim.
CONFIG = {
    "decision": {
        "enter_rule": "any",
        "exit_rule": "all",
        "medium_action": "monitor_only",
        "consecutive_windows_to_escalate": 3,
        "consecutive_windows_to_relax": 3,
        "min_plan_hold_sim_s": 90,
        "approach_switch_margin": 1.25,
        "approach_switch_min_queue_per_lane": 2.0,
        "thresholds": {
            "high_enter": {
                "avg_queue_length": 12.0,
                "avg_waiting_time_s": 25.0,
                "avg_lane_occupancy_pct": 55.0,
            },
            "high_exit": {
                "avg_queue_length": 8.0,
                "avg_waiting_time_s": 15.0,
                "avg_lane_occupancy_pct": 40.0,
            },
            "medium_enter": {
                "avg_queue_length": 6.0,
                "avg_waiting_time_s": 12.0,
                "avg_lane_occupancy_pct": 30.0,
            },
            "medium_exit": {
                "avg_queue_length": 3.0,
                "avg_waiting_time_s": 6.0,
                "avg_lane_occupancy_pct": 18.0,
            },
        },
    },
    "network": {"junctions": [{"id": "J1"}, {"id": "J2"}, {"id": "J3"}]},
}

WINDOW_MS = 10_000


def window(sim_time_ms, queue=2.0, waiting=4.0, occupancy=10.0,
           main_queue=1.0, side_queue=1.0):
    """Tek bir traffic.metrics penceresi üretir."""
    return {
        "window_end_sim_ms": sim_time_ms,
        "avg_queue_length": queue,
        "avg_waiting_time_s": waiting,
        "avg_lane_occupancy_pct": occupancy,
        "main_queue_per_lane": main_queue,
        "side_queue_per_lane": side_queue,
    }


def calm(sim_time_ms, **kwargs):
    """Tüm göstergelerin çıkış eşiklerinin altında olduğu sakin pencere."""
    return window(sim_time_ms, queue=2.0, waiting=4.0, occupancy=10.0, **kwargs)


def congested(sim_time_ms, **kwargs):
    """Üç göstergenin de yüksek giriş eşiğini aştığı pencere."""
    return window(sim_time_ms, queue=20.0, waiting=40.0, occupancy=70.0, **kwargs)


class ThresholdRuleTest(unittest.TestCase):

    def setUp(self):
        self.config = DecisionConfig.from_config(CONFIG)
        self.state = JunctionState(junction_id="J1")

    def feed(self, windows):
        """Pencereleri sırayla işler, üretilen kararları döndürür."""
        return [d for d in (evaluate(self.state, w, self.config)
                            for w in windows) if d is not None]

    # --- ardışık pencere şartı ---

    def test_iki_pencere_yuksek_kalirsa_plan_degismez(self):
        """Ardışık pencere şartı 3; anlık sıçrama müdahale ettirmemeli."""
        decisions = self.feed([congested(WINDOW_MS), congested(2 * WINDOW_MS)])
        self.assertEqual(decisions, [])
        self.assertEqual(self.state.active_plan, PLAN_FIXED)

    def test_ucuncu_pencerede_plan_degisir(self):
        decisions = self.feed([congested(i * WINDOW_MS) for i in (1, 2, 3)])
        self.assertEqual(len(decisions), 1)
        self.assertEqual(decisions[0].from_plan, PLAN_FIXED)
        self.assertEqual(decisions[0].congestion_level, "high")
        self.assertIn("3_consecutive_windows", decisions[0].reason)

    def test_arada_sakin_pencere_sayaci_sifirlar(self):
        """Yüksek, yüksek, sakin, yüksek, yüksek: hâlâ 3 ardışık yok."""
        decisions = self.feed([
            congested(WINDOW_MS),
            congested(2 * WINDOW_MS),
            calm(3 * WINDOW_MS),
            congested(4 * WINDOW_MS),
            congested(5 * WINDOW_MS),
        ])
        self.assertEqual(decisions, [])

    # --- hangi plan seçiliyor ---

    def test_ana_yol_sikisiksa_plan_1_secilir(self):
        decisions = self.feed([
            congested(i * WINDOW_MS, main_queue=9.0, side_queue=2.0)
            for i in (1, 2, 3)
        ])
        self.assertEqual(decisions[0].target_plan, PLAN_MAIN_PRIORITY)
        self.assertEqual(decisions[0].dominant_approach, "main")

    def test_yan_yol_sikisiksa_plan_2_secilir(self):
        decisions = self.feed([
            congested(i * WINDOW_MS, main_queue=2.0, side_queue=9.0)
            for i in (1, 2, 3)
        ])
        self.assertEqual(decisions[0].target_plan, PLAN_SIDE_PRIORITY)
        self.assertEqual(decisions[0].dominant_approach, "side")

    # --- minimum plan tutma süresi ---

    def test_kilit_dolmadan_ikinci_degisiklik_olmaz(self):
        """İlk değişiklikten sonra 90 sn dolmadan plan yeniden değişmemeli."""
        self.feed([congested(i * WINDOW_MS) for i in (1, 2, 3)])
        self.assertEqual(self.state.active_plan, PLAN_MAIN_PRIORITY)

        # 30 sn boyunca sakin: ardışık 3 pencere şartı sağlanıyor ama
        # kilit (90 sn) henüz dolmadı.
        decisions = self.feed([calm(i * WINDOW_MS) for i in (4, 5, 6)])
        self.assertEqual(decisions, [])
        self.assertEqual(self.state.active_plan, PLAN_MAIN_PRIORITY)

    def test_kilit_dolunca_sabit_plana_donulur(self):
        self.feed([congested(i * WINDOW_MS) for i in (1, 2, 3)])
        # 30. sn'de değişti; 120. sn'de kilit dolmuş olur.
        decisions = self.feed([calm(i * WINDOW_MS) for i in range(4, 13)])
        self.assertEqual(len(decisions), 1)
        self.assertEqual(decisions[0].target_plan, PLAN_FIXED)
        self.assertIn("below_high_exit", decisions[0].reason)

    # --- hysteresis ---

    def test_cikis_esiginin_ustunde_kalan_pencere_seviyeyi_dusurmez(self):
        """Giriş eşiğinin altı ama çıkış eşiğinin üstü: hâlâ high.

        avg_queue_length = 10 → high_enter (12) altında ama
        high_exit (8) üstünde. Tek eşik olsaydı seviye burada düşerdi.
        """
        self.feed([congested(i * WINDOW_MS) for i in (1, 2, 3)])
        evaluate(self.state, window(4 * WINDOW_MS, queue=10.0, waiting=20.0,
                                    occupancy=50.0), self.config)
        self.assertEqual(self.state.level, "high")

    def test_orta_seviye_plan_degistirmez(self):
        """medium yalnızca izleme bölgesi; komut üretmemeli."""
        orta = window(WINDOW_MS, queue=7.0, waiting=13.0, occupancy=35.0)
        decisions = self.feed([orta, window(2 * WINDOW_MS, queue=7.0,
                                            waiting=13.0, occupancy=35.0),
                               window(3 * WINDOW_MS, queue=7.0, waiting=13.0,
                                      occupancy=35.0)])
        self.assertEqual(decisions, [])
        self.assertEqual(self.state.level, "medium")
        self.assertEqual(self.state.active_plan, PLAN_FIXED)

    def test_tek_gosterge_yeterli_yukselmek_icin(self):
        """enter_rule = any: kuyruk normalken bekleme süresi patlarsa."""
        decisions = self.feed([
            window(i * WINDOW_MS, queue=2.0, waiting=40.0, occupancy=10.0,
                   main_queue=5.0, side_queue=1.0)
            for i in (1, 2, 3)
        ])
        self.assertEqual(len(decisions), 1)

    def test_dusmek_icin_ucu_birden_gerekli(self):
        """exit_rule = all: biri hâlâ yüksekken seviye düşmemeli."""
        self.feed([congested(i * WINDOW_MS) for i in (1, 2, 3)])
        # Kuyruk ve doluluk rahatladı ama bekleme hâlâ çıkış eşiğinin üstünde.
        evaluate(self.state, window(4 * WINDOW_MS, queue=2.0, waiting=30.0,
                                    occupancy=10.0), self.config)
        self.assertEqual(self.state.level, "high")

    # --- plan_1 <-> plan_2 doğrudan geçiş ---

    def test_karsi_kol_marji_asmazsa_gecis_olmaz(self):
        """Fark %25'in altında kaldığı sürece plan değişmemeli."""
        self.feed([congested(i * WINDOW_MS, main_queue=9.0, side_queue=2.0)
                   for i in (1, 2, 3)])
        self.assertEqual(self.state.active_plan, PLAN_MAIN_PRIORITY)

        # Yan yol 10, ana yol 9: 1.25 katı değil (11.25 gerekirdi).
        decisions = self.feed([
            congested(i * WINDOW_MS, main_queue=9.0, side_queue=10.0)
            for i in range(4, 20)
        ])
        self.assertEqual(decisions, [])
        self.assertEqual(self.state.active_plan, PLAN_MAIN_PRIORITY)

    def test_karsi_kol_hem_marji_hem_tabani_asarsa_gecis_olur(self):
        self.feed([congested(i * WINDOW_MS, main_queue=9.0, side_queue=2.0)
                   for i in (1, 2, 3)])
        decisions = self.feed([
            congested(i * WINDOW_MS, main_queue=4.0, side_queue=12.0)
            for i in range(4, 20)
        ])
        self.assertEqual(len(decisions), 1)
        self.assertEqual(decisions[0].from_plan, PLAN_MAIN_PRIORITY)
        self.assertEqual(decisions[0].target_plan, PLAN_SIDE_PRIORITY)

    def test_sifira_yakin_kuyrukta_oran_tetiklemez(self):
        """Taban şartının sebebi: 0.4'e karşı 0.6 da 1.25 katıdır.

        Mutlak taban (2.0) olmasaydı neredeyse boş bir kavşakta plan
        oranlar yüzünden gidip gelirdi.
        """
        self.feed([congested(i * WINDOW_MS, main_queue=9.0, side_queue=2.0)
                   for i in (1, 2, 3)])
        decisions = self.feed([
            congested(i * WINDOW_MS, main_queue=0.4, side_queue=0.6)
            for i in range(4, 20)
        ])
        self.assertEqual(decisions, [])
        self.assertEqual(self.state.active_plan, PLAN_MAIN_PRIORITY)

    def test_orta_seviye_karsi_kola_gecisi_tetiklemez(self):
        """medium pencereler doğrudan plan geçişi sayacını ilerletmemeli.

        Yüksek ve orta pencereler dönüşümlü geliyor ve her ikisinde de yan
        yol baskın. Doğru davranış: orta pencere sayacı sıfırlar, bu yüzden
        üç ARDIŞIK yüksek pencere hiç oluşmaz ve plan değişmez.

        Bu testin ayrı bir değeri var: "medium plan değiştirmez" kuralını
        tek başına ölçüyor. Sadece üst üste orta pencere verseydik kural
        bozulsa bile test yeşil kalırdı, çünkü ardışık sayaç zaten
        tetiklenmezdi.
        """
        self.feed([congested(i * WINDOW_MS, main_queue=9.0, side_queue=2.0)
                   for i in (1, 2, 3)])
        self.assertEqual(self.state.active_plan, PLAN_MAIN_PRIORITY)

        windows = []
        for i in range(4, 31):
            if i % 2 == 0:
                windows.append(congested(i * WINDOW_MS, main_queue=4.0,
                                         side_queue=12.0))
            else:
                windows.append(window(i * WINDOW_MS, queue=7.0, waiting=13.0,
                                      occupancy=35.0, main_queue=4.0,
                                      side_queue=12.0))

        decisions = self.feed(windows)
        self.assertEqual(decisions, [])
        self.assertEqual(self.state.active_plan, PLAN_MAIN_PRIORITY)

    # --- kavşak bazlı eşik ezmesi ---

    def test_kavsak_bazli_esik_ezmesi_uygulanir(self):
        config_dict = {
            "decision": CONFIG["decision"],
            "network": {
                "junctions": [
                    {"id": "J1"},
                    {"id": "J2", "thresholds_override": {
                        "high_enter": {
                            "avg_queue_length": 30.0,
                            "avg_waiting_time_s": 60.0,
                            "avg_lane_occupancy_pct": 90.0,
                        },
                    }},
                ]
            },
        }
        config = DecisionConfig.from_config(config_dict)
        state = JunctionState(junction_id="J2")

        # J1 için yüksek sayılan değerler J2'nin ezilmiş eşiğinin altında.
        for i in (1, 2, 3, 4):
            self.assertIsNone(evaluate(state, congested(i * WINDOW_MS), config))
        self.assertNotEqual(state.level, "high")


if __name__ == "__main__":
    unittest.main(verbosity=2)
