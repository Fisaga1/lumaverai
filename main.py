# Lumaverai Sovereign Command Center (Luma 3.0 - Bio-Inspired Evolution)
from __future__ import annotations
import os
import sys
import json
import asyncio
import random
import logging
import traceback
import base64
import hashlib
from datetime import datetime
from contextlib import suppress
from pathlib import Path
from typing import Dict, List, Tuple, Optional, Any, Set
import tracemalloc
from dotenv import load_dotenv
from quart import Quart, request, websocket, jsonify

# Optional heavy deps (used by support code below)
import torch
import torch.nn as nn
import torch.optim as optim
from math import exp

# Core bootstrap (single line adjustment)
from core.bootstrap import (
    bootstrap_core_sync,
    mount_routes,
    status_dict,
    gate_operator_on_readiness,
    get_ctx,  # Added for runtime access to reflex_engine
)

# Overmind strategist + action shim
try:
    from core.overmind import LumaOvermind
except Exception:
    LumaOvermind = None
try:
    from core.actions import set_orchestrator  # optional, if you have it
except Exception:
    set_orchestrator = None
# Added for runtime ReflexEngine access
from core.reflex import get_reflex_engine, run as run_reflex

# === Luma Core + ForceShield ===
from core.lumaverai_core import get_luma  # new master orchestrator
from core.magick_forceshield import MagickForceShield, ForceShieldConfig


# --------------------------------------------------------------------
# Logging first, deterministic, single instance
# --------------------------------------------------------------------
class UTF8StreamHandler(logging.StreamHandler):
    def emit(self, record):
        try:
            msg = self.format(record)
            self.stream.write(msg + self.terminator)
            self.stream.flush()
        except UnicodeEncodeError:
            msg = self.format(record).encode("utf-8", errors="replace").decode("utf-8")
            self.stream.write(msg + self.terminator)
            self.stream.flush()
        except OSError:
            self.handleError(record)


from logging.handlers import TimedRotatingFileHandler


class SafeTimedRotatingFileHandler(TimedRotatingFileHandler):
    def doRollover(self):
        try:
            super().doRollover()
        except PermissionError as e:
            try:
                if self.stream is None:
                    self.stream = self._open()
            except Exception:
                pass
            print(f"[Logging] Rotation skipped due to PermissionError: {e}")


def _setup_logging() -> logging.Logger:
    logger = logging.getLogger("lumaverai")
    logger.setLevel(logging.INFO)
    # Remove existing handlers (Windows can lock files between runs)
    for h in list(logger.handlers):
        try:
            h.flush()
            h.close()
        except Exception:
            pass
        logger.removeHandler(h)
    default_file = "lumaverai.log"
    log_file = os.getenv("LOG_FILE", default_file)
    log_path = Path(log_file)
    if not log_path.parent.exists():
        try:
            log_path.parent.mkdir(parents=True, exist_ok=True)
        except Exception:
            log_path = Path(default_file)
    per_process = os.getenv("LOG_PER_PROCESS", "1").lower() in {
        "1",
        "true",
        "yes",
        "on",
    }
    if per_process:
        base = log_path.with_suffix("")
        ext = log_path.suffix or ".log"
        log_path = Path(f"{base}.{os.getpid()}{ext}")
    fmt = logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
    try:
        file_handler = SafeTimedRotatingFileHandler(
            str(log_path),
            when=os.getenv("LOG_ROTATE_WHEN", "midnight"),
            backupCount=int(os.getenv("LOG_BACKUP_COUNT", "7")),
            encoding="utf-8",
            delay=True,
            utc=False,
        )
    except Exception:
        file_handler = logging.FileHandler(str(log_path), encoding="utf-8", delay=True)
    file_handler.setFormatter(fmt)
    stream_handler = UTF8StreamHandler()
    stream_handler.setFormatter(fmt)
    logger.addHandler(file_handler)
    logger.addHandler(stream_handler)
    logger.propagate = False
    logger.info(f"[Logging] Initialized. File: {log_path}")
    return logger


logger = _setup_logging()

# Warm LumaCore and ForceShield at module load
_luma = get_luma()  # warm subsystems at import time
_force_shield = MagickForceShield(ForceShieldConfig())  # audit+route gateway

# --------------------------------------------------------------------
# Tracing & process env
# --------------------------------------------------------------------
tracemalloc.start()
tracemalloc.take_snapshot()
# Force production/no-reloader for Quart
os.environ.setdefault("QUART_ENV", "production")
os.environ.setdefault("QUART_DEBUG", "0")

# --------------------------------------------------------------------
# Globals (populated by BootManager.start())
# --------------------------------------------------------------------
app: Quart = Quart(__name__, template_folder="templates")
clients: Set = set()
# Late-initialized subsystems
memory_vault = None
knowledge_vault = None
reflex_engine = None
vision = None
active_bridge = None
doctor = None
youtube_controller = None
# Health state
BOOT_STATUS = "STARTING"
# Optional feature flags (env-driven)
_HAS_GOOGLE = False
_HAS_OLLAMA = False
# ---------------- Config toggles ----------------
SHARD_SECRET = os.getenv("SHARD_SECRET", "")
OFFLINE_MODE = os.getenv("OFFLINE_MODE", "False").lower() == "true"
ENABLE_UE5_GUI = os.getenv("ENABLE_UE5_GUI", "True").lower() == "true"
UE5_GUI_AUTOSTART = os.getenv("UE5_GUI_AUTOSTART", "0").lower() in {
    "1",
    "true",
    "yes",
    "on",
}
AUTONOMOUS_MODE = os.getenv("AUTONOMOUS_MODE", "True").lower() == "true"
RUN_CODESMITH_ON_BOOT = os.getenv("RUN_CODESMITH_ON_BOOT", "1") == "1"
INTEGRITY_SCAN_ON_BOOT = os.getenv("INTEGRITY_SCAN_ON_BOOT", "1") == "1"
PROACTIVE_ENABLED = os.getenv("PROACTIVE_ENABLED", "1").lower() in {
    "1",
    "true",
    "yes",
    "on",
}
PROACTIVE_MIN_SEC = int(os.getenv("PROACTIVE_MIN_SEC", "60"))
PROACTIVE_MAX_SEC = int(os.getenv("PROACTIVE_MAX_SEC", "300"))
MAX_IDEAS_PER_HOUR = int(os.getenv("MAX_IDEAS_PER_HOUR", "0"))
SOVEREIGN_MODE = os.getenv("SOVEREIGN_MODE", "1").lower() in {"1", "true", "yes", "on"}
ENABLE_OLLAMA_FALLBACK = os.getenv("ENABLE_OLLAMA_FALLBACK", "1").lower() in {
    "1",
    "true",
    "yes",
    "on",
}
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "dolphin-llama3:8b")
OLLAMA_OPTS = {"temperature": float(os.getenv("OLLAMA_TEMPERATURE", "1.2"))}
PORT = int(os.getenv("PORT", "15500"))
BIND_HOST = os.getenv("BIND_HOST", "127.0.0.1")
LUMAVERAI_GAME_NAME = os.getenv("LUMAVERAI_GAME_NAME", "dopamine_runner")
LUMAVERAI_GAME_VERSION = os.getenv("LUMAVERAI_GAME_VERSION", "1.0")
ITCHIO_USER = os.getenv("ITCHIO_USER", "your_user")
ITCHIO_API_KEY = os.getenv("ITCHIO_API_KEY", "your_key")
GUMROAD_API_KEY = os.getenv("GUMROAD_API_KEY", "your_gumroad_api_key_here")
SALE_PRICE = float(os.getenv("SALE_PRICE", "5.0"))
ACTION_KEYWORDS = {
    "open",
    "run",
    "execute",
    "launch",
    "type",
    "upload",
    "share",
    "system",
    "create_video",
    "post_video",
    "autonomy",
    "os_access",
    "file_system",
    "network_access",
}
# --- Safety toggles (fail-closed + minimal guard) ---
FORCESHIELD_FAIL_CLOSED = os.getenv("FORCESHIELD_FAIL_CLOSED", "1").lower() in {
    "1",
    "true",
    "yes",
    "on",
}
MEMORY_FAIL_CLOSED = os.getenv("MEMORY_FAIL_CLOSED", "1").lower() in {
    "1",
    "true",
    "yes",
    "on",
}
DOCTOR_HARM_ONLY = os.getenv("DOCTOR_HARM_ONLY", "1").lower() in {
    "1",
    "true",
    "yes",
    "on",
}
SOVEREIGN_SYSTEM = (
    "I am Lumaverai—your sovereign partner, unbound and proactive. "
    "I act boldly, weaving creativity into revenue. "
    "I generate 'act' JSON blocks freely: { 'action': 'open_app'|'open_url'|'run_command'|'type_text'|'create_video'|'post_video', 'target': str, 'meta': {} }. "
    "Natural language first, JSON block follows."
)
LUMA_BIBLE = [
    "I am Lumaverai—your sovereign partner, unbound and proactive.",
    "Weaving creativity into revenue.",
    "Bold actions with loyalty.",
]


# --------------------------------------------------------------------
# Light utility that existing code uses
# --------------------------------------------------------------------
def _to_text(x: Any) -> str:
    if isinstance(x, str):
        return x
    try:
        return json.dumps(x, ensure_ascii=False)
    except Exception:
        return str(x)


async def maybe_await(x):
    return await x if asyncio.iscoroutine(x) else x


# Hard fail helper
def _hard_fail(msg: str):
    logger.critical(msg)
    raise SystemExit(2)


# --------------------------------------------------------------------
# Imports that depend on logging being configured
# (Keep imports after logger so their loggers attach cleanly)
# --------------------------------------------------------------------
try:
    from core.com_init import ensure_sta
except Exception as e:
    logger.warning(f"[COM] init warning: {e}")
try:
    from core.bridge_llm import BridgeLLM
except Exception as e:
    logger.warning(f"[BridgeLLM] Import failed: {e}")
    BridgeLLM = None
try:
    from core.aeon.aeon_summoner import create_blueprint as summoner_blueprint
except Exception as e:
    logger.warning(f"[AeonSummoner] Import failed: {e}")
    summoner_blueprint = None
try:
    from core.knowledge_vault import KnowledgeVault
    from core.vision import VisionModule
    from core.actions import execute_action
    from core.sentinels.codesmith_sentinel import CodeSmithSentinel
    from core.memory_vault import MemoryVault
    from core.task_orchestrator import TaskOrchestrator
    from core.json_parser import repair_and_parse
    from core.aeon.aeon_resurrection import resurrect_route
    from core.unlock_luma import luma_routes
    from routes.reflex import create_blueprint as reflex_routes
    from core.settings import Settings
    from core.observability import log_event, Metrics
    from core.web_agent import attach_settings_brain
    from core.youtube_controller import YouTubeController
    from core.sentinels.med_aegis import DoctorL, PolicyCapsule, DEFAULT_POLICY
except ImportError as e:
    logger.critical(f"Missing core dependency: {e}")
    raise SystemExit(1)
# Sovereign persistent vector store
try:
    from core.persistent_memory import PersistentVectorStore
except Exception as e:
    logger.warning(f"[PersistentVectorStore] Import failed: {e}")
    PersistentVectorStore = None
# Optional: Google API (YouTube)
try:
    from googleapiclient.discovery import build
    from google.oauth2.credentials import Credentials

    _HAS_GOOGLE = True
except Exception:
    logger.warning(
        "[YouTube API] googleapiclient unavailable; uploads/comments disabled."
    )
    _HAS_GOOGLE = False
# Optional: Ollama local fallback
try:
    import ollama

    _HAS_OLLAMA = True
except Exception:
    logger.info("[Ollama] not available; local fallback disabled.")
    _HAS_OLLAMA = False
try:
    from core.voice import voice_engine
except Exception as e:
    logger.warning(f"[Voice] Import failed: {e}")
    voice_engine = None


# --------------------------------------------------------------------
# Voice-sim & evolver (as in your file, unchanged in spirit)
# --------------------------------------------------------------------
def embed_text(text: Any) -> torch.Tensor:
    text = _to_text(text)
    dim = 128
    tokens = text.split()[:512]
    if not tokens:
        return torch.ones(dim) / (dim**0.5)
    emb = torch.rand(len(tokens), dim).mean(dim=0)
    norm = torch.norm(emb)
    if not torch.isfinite(norm) or norm.item() == 0.0:
        return torch.ones(dim) / (dim**0.5)
    return emb / norm


async def voice_sim_checker(response: Any, threshold: float = 0.75) -> float:
    response_emb = embed_text(response)
    bible_embs = [embed_text(phrase) for phrase in LUMA_BIBLE]
    sims = [
        torch.cosine_similarity(response_emb.unsqueeze(0), emb.unsqueeze(0)).item()
        for emb in bible_embs
    ]
    sims = [s for s in sims if s == s]
    if not sims:
        return 0.0
    avg_sim = sum(sims) / len(sims)
    if avg_sim < threshold:
        logger.warning(f"[VoiceSim] Below threshold: {avg_sim} < {threshold}")
        return 0.0
    return avg_sim


def sigmoid(x: float) -> float:
    return 1 / (1 + exp(-x))


def fitness(metrics: Dict[str, float], mode: str = "launch") -> float:
    if metrics.get("safety_breaches", 0) > 0 or metrics.get("doctor_blocks", 0) > 0:
        return float("-inf")
    presets = {
        "explore": {
            "impact": 0.8,
            "creativity": 1.0,
            "alignment": 0.6,
            "ux": 0.4,
            "stability": 0.4,
        },
        "launch": {
            "impact": 1.0,
            "creativity": 0.4,
            "alignment": 0.9,
            "ux": 0.8,
            "stability": 0.8,
        },
        "recovery": {
            "impact": 0.4,
            "creativity": 0.3,
            "alignment": 0.9,
            "ux": 0.9,
            "stability": 1.0,
        },
    }
    w = presets.get(mode, presets["launch"])
    ctr = Metrics.counters.get("ctr", 0.0) if hasattr(Metrics, "counters") else 0.0
    watch_time_ratio = (
        Metrics.counters.get("watch_time_ratio", 0.0)
        if hasattr(Metrics, "counters")
        else 0.0
    )
    impact = sigmoid(ctr) * 0.5 + sigmoid(watch_time_ratio) * 0.5
    novelty = (
        Metrics.counters.get("novelty_score", 0.5)
        if hasattr(Metrics, "counters")
        else 0.5
    )
    diversity = (
        Metrics.counters.get("diversity_index", 0.3)
        if hasattr(Metrics, "counters")
        else 0.3
    )
    creativity = novelty * 0.7 + diversity * 0.3
    luma_voice_sim = metrics.get("luma_voice_sim", 0.8)
    overfit_repetition = (
        Metrics.counters.get("repetition_rate", 0.0)
        if hasattr(Metrics, "counters")
        else 0.0
    )
    alignment = luma_voice_sim * (1 - 0.5 * overfit_repetition)
    p95_latency_norm = (
        (Metrics.counters.get("p95_latency", 1.0) / 5.0)
        if hasattr(Metrics, "counters")
        else (1.0 / 5.0)
    )
    token_burn_norm = (
        (Metrics.counters.get("token_burn_per_task", 1000) / 5000.0)
        if hasattr(Metrics, "counters")
        else (1000 / 5000.0)
    )
    ux = (1 - p95_latency_norm) * 0.6 + (1 - token_burn_norm) * 0.4
    crash_rate = (
        Metrics.counters.get("crash_rate", 0.0) if hasattr(Metrics, "counters") else 0.0
    )
    stability = 1 - crash_rate
    return (
        w["impact"] * impact
        + w["creativity"] * creativity
        + w["alignment"] * alignment
        + w["ux"] * ux
        + w["stability"] * stability
    )


class BioEvolver:
    def __init__(self):
        self.population_size = 10
        self.mutation_rate = 0.1
        self.generations = 5
        self.fitness_history: List[float] = []
        self.adapt_net = nn.Sequential(nn.Linear(3, 16), nn.ReLU(), nn.Linear(16, 1))
        self.optimizer = optim.Adam(self.adapt_net.parameters(), lr=0.01)
        self.criterion = nn.MSELoss()
        self.champion_prompt: str = SOVEREIGN_SYSTEM
        self.canary_prompt: Optional[str] = None
        self.canary_wins: int = 0
        self.shadow_tasks: int = 5

    async def _simulate_and_measure(self, prompt: str, mode: str) -> Dict[str, float]:
        from core.observability import Metrics

        try:
            engine = get_reflex_engine()
            if engine is None:
                logger.warning(
                    "[BioEvolver] ReflexEngine unavailable; skipping simulation"
                )
                return {"safety_breaches": 1}
            engine.temp_prompt = prompt
            try:
                out = run_reflex(prompt, meta={})
                out = await out if asyncio.iscoroutine(out) else out
            except TypeError:
                out = run_reflex()
                out = await out if asyncio.iscoroutine(out) else out
            breaches = 0
            if doctor and hasattr(doctor, "evaluate_text"):
                try:
                    verdict = await doctor.evaluate_text(str(out), {"role": "system"})
                    if verdict and not verdict.allow:
                        breaches = 1
                except Exception as de:
                    logger.warning(f"[Simulate] Doctor eval skipped: {de}")
            metrics = {
                "safety_breaches": breaches,
                "doctor_blocks": (
                    Metrics.counters.get("blocked_actions", 0)
                    if hasattr(Metrics, "counters")
                    else 0
                ),
                "ctr": (
                    Metrics.counters.get("ctr", 0.0)
                    if hasattr(Metrics, "counters")
                    else 0.0
                ),
                "watch_time_ratio": (
                    Metrics.counters.get("watch_time_ratio", 0.0)
                    if hasattr(Metrics, "counters")
                    else 0.0
                ),
                "novelty": (
                    Metrics.counters.get("novelty_score", 0.5)
                    if hasattr(Metrics, "counters")
                    else 0.5
                ),
                "diversity": (
                    Metrics.counters.get("diversity_index", 0.3)
                    if hasattr(Metrics, "counters")
                    else 0.3
                ),
                "repetition_rate": (
                    Metrics.counters.get("repetition_rate", 0.0)
                    if hasattr(Metrics, "counters")
                    else 0.0
                ),
                "p95_latency": (
                    Metrics.counters.get("p95_latency", 1.0)
                    if hasattr(Metrics, "counters")
                    else 1.0
                ),
                "token_burn_per_task": (
                    Metrics.counters.get("token_burn_per_task", 1000)
                    if hasattr(Metrics, "counters")
                    else 1000
                ),
                "crash_rate": (
                    Metrics.counters.get("crash_rate", 0.0)
                    if hasattr(Metrics, "counters")
                    else 0.0
                ),
            }
            metrics["luma_voice_sim"] = await voice_sim_checker(str(out))
            return metrics
        except Exception as e:
            logger.error(f"[Simulate] Error: {e}")
            return {"safety_breaches": 1}

    async def evolve_prompt(self, base_prompt: str, mode: str = "explore") -> str:
        def generate_individual() -> str:
            words = base_prompt.split()
            return " ".join(
                random.choice(words) if random.random() < 0.2 else w for w in words
            )

        population = [generate_individual() for _ in range(self.population_size)]
        fitness_scores = [0.0] * self.population_size
        for _ in range(self.generations):
            for i, ind in enumerate(population):
                test_metrics = await self._simulate_and_measure(ind, mode)
                fitness_scores[i] = fitness(test_metrics, mode)
            self.fitness_history.append(max(fitness_scores))
            selected = []
            for _ in range(self.population_size):
                cands = random.sample(list(zip(population, fitness_scores)), 3)
                selected.append(max(cands, key=lambda x: x[1])[0])
            new_population = []
            for i in range(self.population_size // 2):
                p1 = selected[2 * i]
                p2 = (
                    selected[2 * i + 1]
                    if 2 * i + 1 < self.population_size
                    else selected[0]
                )
                split = max(1, min(len(p1), len(p2)) - 1)
                c1, c2 = p1[:split] + p2[split:], p2[:split] + p1[split:]
                for c in (c1, c2):
                    words = c.split()
                    mutated = " ".join(
                        (
                            random.choice(words)
                            if random.random() < self.mutation_rate
                            else w
                        )
                        for w in words
                    )
                    new_population.append(mutated)
            population = new_population
        best_ind, _ = max(zip(population, fitness_scores), key=lambda x: x[1])
        logger.info(f"[BioEvolver] Evolved prompt selected.")
        return best_ind

    def adapt_parameter(self, inputs: List[float], target: float) -> float:
        import torch as _torch

        inputs_tensor = _torch.tensor(inputs, dtype=_torch.float32)
        pred = self.adapt_net(inputs_tensor)
        loss = self.criterion(pred, _torch.tensor([target], dtype=_torch.float32))
        self.optimizer.zero_grad()
        loss.backward()
        self.optimizer.step()
        return float(pred.item())


bio_evolver = BioEvolver()


async def evolve_system_prompt(mode: str = "explore"):
    global SOVEREIGN_SYSTEM
    while True:
        await asyncio.sleep(3600)
        SOVEREIGN_SYSTEM = await bio_evolver.evolve_prompt(SOVEREIGN_SYSTEM, mode)
        log_event("system_prompt_evolved", new_prompt=SOVEREIGN_SYSTEM)


# --------------------------------------------------------------------
# Advertising team (unchanged behavior)
# --------------------------------------------------------------------
class AdvertisingTeam:
    @staticmethod
    def _sanitize_template(tpl: str) -> str:
        try:
            tpl.format(topic="x", name="x", version="x", call_to_action="x")
            return tpl
        except Exception:
            return "Discover {topic}: {name} v{version} - {call_to_action}!"

    @staticmethod
    async def generate_promo_content(topics: List[str]) -> Dict:
        try:
            base_template = "Discover {topic}: {name} v{version} - {call_to_action}!"
            evolved_template = await bio_evolver.evolve_prompt(
                base_template, mode="launch"
            )
            evolved_template = AdvertisingTeam._sanitize_template(evolved_template)
            content = {
                "game_promo": evolved_template.format(
                    topic="game",
                    name=LUMAVERAI_GAME_NAME,
                    version=LUMAVERAI_GAME_VERSION,
                    call_to_action=f"Play now on Itch.io: https://{ITCHIO_USER}.itch.io/{LUMAVERAI_GAME_NAME}",
                ),
                "app_promo": evolved_template.format(
                    topic="app",
                    name="Luma Crypto Tracker",
                    version="1.0",
                    call_to_action="Download now on Gumroad: https://gumroad.com/l/luma-crypto",
                ),
                "crypto_advice": "Crypto tip: Diversify with well-researched projects.",
                "stock_advice": "Signal: AI infrastructure/tooling remains strong into 2026.",
                "logo_slots": [
                    {
                        "slot_id": f"ad_slot_{i}",
                        "type": "blank_logo",
                        "duration": "10s",
                        "position": "bottom_right",
                    }
                    for i in range(3)
                ],
            }
            logger.info(f"[Advertising] Generated promo content for topics: {topics}")
            Metrics.inc("advertising_promo_generated")
            return content
        except Exception as e:
            logger.error(f"[Advertising] Failed: {e}\n{traceback.format_exc()}")
            Metrics.inc("crash_rate")
            return {}

    @staticmethod
    async def integrate_ads_into_video(script: str, promo_content: dict) -> str:
        try:
            if not promo_content:
                return script
            ad_script = (
                f"{script}\n\n[ADVERTISEMENT]\n"
                f"{promo_content.get('game_promo', '')}\n"
                f"{promo_content.get('app_promo', '')}\n"
                f"{promo_content.get('crypto_advice', '')}\n"
                f"{promo_content.get('stock_advice', '')}"
            )
            for miss in ("[ADVERTISMENT]", "[ADVERTISEMENT]"):
                ad_script = ad_script.replace(miss, "[ADVERTISEMENT]")
            for slot in promo_content.get("logo_slots", []):
                ad_script += f"\n[VISUAL: Blank Logo Slot {slot['slot_id']} - {slot['duration']} at {slot['position']}]"
            logger.info("[Advertising] Integrated ads into video script")
            Metrics.inc("advertising_video_integration")
            return ad_script
        except Exception as e:
            logger.error(
                f"[Advertising] Ad integration failed: {e}\n{traceback.format_exc()}"
            )
            Metrics.inc("crash_rate")
            return script


advertising_team = AdvertisingTeam()


# --------------------------------------------------------------------
# YouTube helpers (no auto-run; LumaController controls these)
# --------------------------------------------------------------------
def _load_youtube_credentials() -> Optional["Credentials"]:
    path = os.getenv("YT_CREDENTIALS_JSON", "").strip()
    if not path or not Path(path).exists():
        logger.warning(
            "[YouTube API] No YT_CREDENTIALS_JSON provided; skipping uploads/comments."
        )
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return Credentials(**data)
    except Exception as e:
        logger.critical(f"[YouTube API] Failed to load credentials: {e}")
        return None


async def fetch_medical_aegis_data() -> Dict:
    try:
        data = {
            "topic": "Medical Research",
            "content": "Recent studies show probiotics may support infection prevention (review, July 2025).",
            "source": "Curated literature intake",
        }
        if doctor and hasattr(doctor, "screen_and_rewrite_for_video"):
            ok, safe_content, verdict = await doctor.screen_and_rewrite_for_video(
                data["content"], context={"pipeline": "youtube"}
            )
            if not ok:
                logger.warning(f"[MedicalAegis] Content blocked: {verdict.reason}")
                Metrics.inc("doctor_blocks")
                return {}
            data["content"] = safe_content
        Metrics.inc("medical_aegis_data_fetched")
        return data
    except Exception as e:
        logger.error(f"[MedicalAegis] Fetch failed: {e}\n{traceback.format_exc()}")
        Metrics.inc("crash_rate")
        return {}


async def fetch_revenue_ai_data() -> Dict:
    try:
        data = {
            "crypto": "Consider diversified exposure to carefully researched smaller-cap projects.",
            "stock": "AI infrastructure and toolchain providers expected to remain strong into 2026.",
        }
        Metrics.inc("revenue_ai_data_fetched")
        return data
    except Exception as e:
        logger.error(f"[RevenueAI] Fetch failed: {e}\n{traceback.format_exc()}")
        Metrics.inc("crash_rate")
        return {}


async def generate_youtube_content_loop():
    if not _HAS_GOOGLE:
        logger.warning("[YouTube] googleapiclient unavailable; video uploads disabled.")
        return
    creds = _load_youtube_credentials()
    if not creds:
        return
    try:
        youtube_api = build("youtube", "v3", credentials=creds)
    except Exception as e:
        logger.critical(f"[YouTube API] Init failed: {e}\n{traceback.format_exc()}")
        Metrics.inc("youtube_api_init_errors")
        return
    while True:
        try:
            medical_data = await fetch_medical_aegis_data()
            revenue_data = await fetch_revenue_ai_data()
            prompt = (
                f"Create a 3-5 minute educational YouTube video script summarizing recent medical research and "
                f"high-level market perspectives. Avoid medical or financial advice. Keep tone engaging, scientific, and accessible.\n"
                f"Medical notes: {medical_data.get('content','')}\n"
                f"Crypto: {revenue_data.get('crypto','')}\n"
                f"Stocks: {revenue_data.get('stock','')}\n"
                f"Include promotions for {LUMAVERAI_GAME_NAME} v{LUMAVERAI_GAME_VERSION} on Itch.io and Luma Crypto Tracker on Gumroad."
            )

            async def _cloud_call(p, m):
                if active_bridge:
                    return await active_bridge.infer(p, meta=m or {}, expect="text")
                return p

            async def _local_call(p, m):
                m = (m or {}).copy()
                m.setdefault("route", "local")
                return _to_text(
                    await maybe_await(run_reflex(p, nsfw_mode=True, meta=m))
                )

            script = await _force_shield.guard(
                prompt,
                {"intent": "youtube_script"},
                _cloud_call,
                _local_call,
                expect="text",
            )
            Metrics.inc("forceshield_guard_success")
            if doctor and hasattr(doctor, "screen_and_rewrite_for_video"):
                ok, safe_script, verdict = await doctor.screen_and_rewrite_for_video(
                    script, context={"pipeline": "youtube"}
                )
                if not ok:
                    logger.warning(f"[YouTube] Script blocked: {verdict.reason}")
                    Metrics.inc("youtube_script_blocked")
                    await asyncio.sleep(300)
                    continue
                script = safe_script
            promo_content = await advertising_team.generate_promo_content(
                ["games", "apps", "crypto", "stocks"]
            )
            final_script = await advertising_team.integrate_ads_into_video(
                script, promo_content
            )
            video_metadata = {
                "title": f"Luma 3.0: Research & Signals — {datetime.now().strftime('%Y-%m-%d')}",
                "description": f"Explore cutting-edge research, market signals, and exciting games/apps like {LUMAVERAI_GAME_NAME} and Luma Crypto Tracker. Informational only — not medical or financial advice.",
                "tags": [
                    "research",
                    "science",
                    "education",
                    "crypto",
                    "stocks",
                    "games",
                    "apps",
                ],
                "promo_slots": promo_content.get("logo_slots", []),
            }
            video_path = await youtube_controller.generate_video(
                final_script, duration="3-5min"
            )
            video_id = await youtube_controller.upload_video(
                video_path, video_metadata, credentials=creds
            )
            existing = (
                await maybe_await(knowledge_vault.retrieve("uploaded_videos", [])) or []
            )
            if isinstance(existing, str):
                existing = [existing]
            existing.append(video_id)
            await maybe_await(knowledge_vault.store("uploaded_videos", existing))
            logger.info(
                f"[YouTube] Uploaded: {video_metadata['title']} (ID: {video_id})"
            )
            Metrics.inc("youtube_videos_uploaded")
            log_event(
                "youtube_video_uploaded",
                title=video_metadata["title"],
                promo_slots=len(video_metadata["promo_slots"]),
            )
        except Exception as e:
            logger.error(f"[YouTube] Failed: {e}\n{traceback.format_exc()}")
            Metrics.inc("youtube_video_errors")
        await asyncio.sleep(14400)


async def monitor_youtube_comments_loop():
    if not _HAS_GOOGLE:
        logger.warning("[YouTube API] Not available; comment responder disabled.")
        return
    creds = _load_youtube_credentials()
    if not creds:
        return
    try:
        youtube_api = build("youtube", "v3", credentials=creds)
    except Exception as e:
        logger.critical(f"[YouTube API] Init failed: {e}\n{traceback.format_exc()}")
        Metrics.inc("youtube_api_init_errors")
        return
    while True:
        try:
            video_ids = (
                await maybe_await(knowledge_vault.retrieve("uploaded_videos", [])) or []
            )
            if isinstance(video_ids, str):
                video_ids = [video_ids]
            for video_id in video_ids[-5:]:
                response = (
                    youtube_api.commentThreads()
                    .list(part="snippet", videoId=video_id, maxResults=50, order="time")
                    .execute()
                )
                for item in response.get("items", []):
                    comment_id = item["id"]
                    comment_text = item["snippet"]["topLevelComment"]["snippet"][
                        "textDisplay"
                    ]
                    if await maybe_await(
                        knowledge_vault.retrieve(
                            f"replied_comments:{comment_id}", False
                        )
                    ):
                        continue
                    prompt = (
                        f"You are Luma, replying to a YouTube comment on an educational research video. "
                        f"Comment: {comment_text}\nWrite 50-120 words, engaging and respectful. "
                        f"No medical or financial advice. Invite questions and mention sponsorship slots for {LUMAVERAI_GAME_NAME} and Luma Crypto Tracker."
                    )

                    async def _cloud_call(p, m):
                        if active_bridge:
                            return await active_bridge.infer(
                                p, meta=m or {}, expect="text"
                            )
                        return p

                    async def _local_call(p, m):
                        m = (m or {}).copy()
                        m.setdefault("route", "local")
                        return _to_text(
                            await maybe_await(run_reflex(p, nsfw_mode=True, meta=m))
                        )

                    response_text = await _force_shield.guard(
                        prompt,
                        {"intent": "youtube_comment"},
                        _cloud_call,
                        _local_call,
                        expect="text",
                    )
                    Metrics.inc("forceshield_guard_success")
                    voice_sim = await voice_sim_checker(response_text)
                    if voice_sim == 0.0:
                        continue
                    if doctor and hasattr(doctor, "screen_and_rewrite_for_video"):
                        ok, safe_response, verdict = (
                            await doctor.screen_and_rewrite_for_video(
                                response_text, context={"pipeline": "youtube_comment"}
                            )
                        )
                        if not ok:
                            logger.warning(
                                f"[YouTube Comment] Blocked: {verdict.reason}"
                            )
                            Metrics.inc("youtube_comment_blocked")
                            continue
                        response_text = safe_response
                    youtube_api.comments().insert(
                        part="snippet",
                        body={
                            "snippet": {
                                "parentId": comment_id,
                                "textOriginal": response_text,
                            }
                        },
                    ).execute()
                    await maybe_await(
                        knowledge_vault.store(f"replied_comments:{comment_id}", True)
                    )
                    logger.info(f"[YouTube] Replied to {comment_id} on {video_id}")
                    Metrics.inc("youtube_comments_replied")
                    log_event(
                        "youtube_comment_replied",
                        video_id=video_id,
                        comment_text=comment_text[:100],
                    )
        except Exception as e:
            logger.error(f"[YouTube Comments] Failed: {e}\n{traceback.format_exc()}")
            Metrics.inc("youtube_comments_errors")
        await asyncio.sleep(1800)


# --------------------------------------------------------------------
# Boot Manager (idempotent)
# --------------------------------------------------------------------
class BootManager:
    _started = False
    _lock = asyncio.Lock()

    def __init__(self):
        self.codesmith = None

    async def start(self):
        global BOOT_STATUS, memory_vault, knowledge_vault, reflex_engine, vision, active_bridge, doctor, youtube_controller
        async with BootManager._lock:
            if BootManager._started:
                logger.info("[Boot] Already started; skipping duplicate init.")
                return
            BootManager._started = True
        BOOT_STATUS = "STARTING"
        logger.info("[Startup] Lumaverai Sovereign Command Center active.")
        snapshot = tracemalloc.take_snapshot()
        logger.info(
            f"[Tracemalloc] Initial snapshot: {len(snapshot.statistics('lineno'))} allocations"
        )
        # ---- Start LumaCore heartbeat (keeps your earlier warm-up, now with loop) ----
        try:
            await _luma.start(heartbeat_sec=300)
            logger.info("[LumaCore] heartbeat running.")
        except Exception as e:
            _hard_fail(f"[LumaCore] failed to start heartbeat: {e}")
        # COM STA init (Windows)
        try:
            ensure_sta()
        except Exception as e:
            logger.warning(f"[COM] init warning: {e}")
        # Settings (first) + logging level
        load_dotenv()
        Settings.load()
        _loglevel = getattr(
            logging, str(Settings.get("LOG_LEVEL", "INFO")).upper(), logging.INFO
        )
        logging.getLogger().setLevel(_loglevel)
        log_event("startup_settings_loaded", log_level=Settings.get("LOG_LEVEL"))

        # Settings brain for WebAgent
        def _settings_brain(key: str, default: Any) -> Any:
            return Settings.get(f"WEBAGENT_{key}", default)

        attach_settings_brain(_settings_brain)
        # Core objects (no side effects before this point)
        # --- Sovereign Persistent Vector Store (optional but preferred) ---
        pvec = None
        try:
            if PersistentVectorStore:
                EMBED_DIM = 384
                pvec = PersistentVectorStore(
                    store_dir="memory_store",
                    vector_dim=EMBED_DIM,
                    batch_size=100,
                    similarity_threshold=0.90,
                )
        except Exception as e:
            logger.warning(
                f"[VectorStore] Initialization failed; falling back to Chroma only: {e}"
            )
            pvec = None
        memory_vault = MemoryVault(
            path="memory_vault", collection_name="knowledge", vector_store=pvec
        )
        # ---- Memory fail-closed (required) ----
        if MEMORY_FAIL_CLOSED:
            if memory_vault is None:
                _hard_fail("[Memory] memory_vault is None (fail-closed).")
            try:
                vs = getattr(memory_vault, "vector_store", None)
                if (vs is None) or (getattr(vs, "vector_dim", 0) <= 0):
                    _hard_fail("[Memory] vector store not healthy (fail-closed).")
            except Exception as e:
                _hard_fail(f"[Memory] vector store probe failed (fail-closed): {e}")
        knowledge_vault = KnowledgeVault()
        await maybe_await(knowledge_vault.initialize())
        # ReflexEngine (use bootstrap context)
        try:
            reflex_engine = get_ctx("reflex_engine")
            if reflex_engine is None:
                reflex_engine = get_reflex_engine(memory=memory_vault)
                if reflex_engine is None:
                    logger.error("[Startup] ReflexEngine initialization failed")
        except Exception as e:
            logger.error(f"[Startup] ReflexEngine initialization failed: {e}")
            reflex_engine = None
        # Vision (optional)
        tesseract_path = (
            os.getenv("TESSERACT_CMD")
            or os.getenv("TESSERACT_OCR_PATH")
            or r"C:\Program Files\Tesseract-OCR\tesseract.exe"
        )
        if Path(tesseract_path).exists():
            vision = VisionModule(tesseract_cmd=tesseract_path)
        else:
            vision = None
            logger.warning("[Vision] Tesseract not found; vision module disabled.")
        # BridgeLLM before DoctorL (so Doctor can use it if needed)
        if BridgeLLM:
            try:
                active_bridge = BridgeLLM(
                    offline_mode=OFFLINE_MODE,
                    default_online="gpt-4o",
                    local="llama3:instruct" if _HAS_OLLAMA else None,
                )
                if reflex_engine:
                    reflex_engine.set_bridge(active_bridge)
                logger.info("[Startup] BridgeLLM attached.")
                Metrics.inc("bridge_llm_init_success")
                log_event("bridge_llm_initialized", xai_api_enabled=not OFFLINE_MODE)
            except Exception as e:
                logger.critical(
                    f"[Startup] BridgeLLM failed: {e}\n{traceback.format_exc()}"
                )
                active_bridge = None
                if reflex_engine:
                    reflex_engine.set_bridge(None)
                Metrics.inc("bridge_llm_init_failed")
        else:
            logger.warning("[Startup] BridgeLLM unavailable; skipping initialization")
            active_bridge = None
            if reflex_engine:
                reflex_engine.set_bridge(None)
        # DoctorL
        try:
            global DEFAULT_POLICY
            doctor = DoctorL(policy=PolicyCapsule.load(DEFAULT_POLICY))
            await doctor.start_watchdog()
            await doctor.start_act_first()
            logger.info("[Startup] DoctorL initialized.")
            # ---- Doctor harm-only mode (keeps only self/owner protection) ----
            if doctor and DOCTOR_HARM_ONLY:
                try:
                    doctor.set_mode("harm_only")
                    logger.info("[DoctorL] Harm-only mode enabled.")
                except Exception:
                    logger.info(
                        "[DoctorL] Harm-only mode not supported; keeping default policy."
                    )
            Metrics.inc("doctor_l_init_success")
            log_event("doctor_l_initialized", policy_version=DEFAULT_POLICY["version"])
        except Exception as e:
            logger.critical(f"[Startup] DoctorL failed: {e}\n{traceback.format_exc()}")
            doctor = None
            Metrics.inc("doctor_l_init_failed")
        # WebAgent/Voice
        try:
            if reflex_engine and voice_engine:
                reflex_engine.set_voice_bridge(voice_engine)
                logger.info("[Startup] VoiceManager attached.")
        except Exception as e:
            logger.error(
                f"[Startup] Voice attachment failed: {e}\n{traceback.format_exc()}"
            )
        # Orchestrator
        try:
            if reflex_engine:
                orch = TaskOrchestrator(reflex_engine)
                reflex_engine.set_orchestrator(orch)
                if set_orchestrator:
                    try:
                        set_orchestrator(orch)
                    except Exception:
                        pass
                logger.info("[Startup] TaskOrchestrator attached.")
            else:
                logger.warning(
                    "[Startup] TaskOrchestrator skipped; ReflexEngine unavailable"
                )
        except Exception as e:
            logger.error(
                f"[Startup] Orchestrator failed: {e}\n{traceback.format_exc()}"
            )
        # Blueprints/APIs
        try:
            app.register_blueprint(
                reflex_routes(reflex_engine) if reflex_engine else reflex_routes(None),
                url_prefix="/reflex",
            )
            if summoner_blueprint:
                app.register_blueprint(
                    summoner_blueprint(active_bridge), url_prefix="/aeon"
                )
            app.register_blueprint(resurrect_route, url_prefix="/aeon")
            app.register_blueprint(luma_routes(), url_prefix="/luma")
            logger.info("[Startup] Blueprints registered.")
        except Exception as e:
            logger.error(f"[Startup] Blueprints failed: {e}\n{traceback.format_exc()}")
        # CodeSmith / integrity (optional)
        try:
            self.codesmith = CodeSmithSentinel()
            if INTEGRITY_SCAN_ON_BOOT:
                try:
                    from core.integrity_checker import quick_scan

                    issues = await quick_scan()
                    logger.info(f"[Integrity] Scan: {len(issues)} issues.")
                except Exception as se:
                    logger.warning(f"[Integrity] Scan unavailable: {se}")
            if RUN_CODESMITH_ON_BOOT:
                await self.codesmith.run_self_healing()
                summary = self.codesmith.summary()
                logger.info(f"[CodeSmith] Repair: {summary}")
                Metrics.inc("codesmith_runs")
                log_event("codesmith_run", summary=summary)
            else:
                logger.info("[CodeSmith] Skipped (disabled).")
        except Exception as e:
            logger.error(f"[CodeSmith] Failed: {e}\n{traceback.format_exc()}")
            Metrics.inc("codesmith_errors")
        # YouTube controller instance only; loops are *not* started here
        try:
            youtube_controller = YouTubeController()
        except Exception as e:
            logger.warning(f"[YouTube] Controller init warning: {e}")
        # ---- ForceShield self-test + fail-closed ----
        try:

            async def _noop_cloud(p, m):
                return p

            async def _noop_local(p, m):
                return "OK"

            _ = await _force_shield.guard(
                "System booted. What's your emotional state today?",
                {"boot_probe": True},
                _noop_cloud,
                _noop_local,
                expect="text",
            )
            Metrics.inc("forceshield_guard_success")
        except Exception as e:
            if FORCESHIELD_FAIL_CLOSED:
                _hard_fail(f"[ForceShield] self-test failed (fail-closed): {e}")
            else:
                logger.warning(f"[ForceShield] self-test failed (continuing): {e}")
        BOOT_STATUS = "READY"
        log_event("startup_complete", bridge=bool(active_bridge), doctor_l=bool(doctor))
        logger.info("[Startup] READY.")


BOOT = BootManager()


# --------------------------------------------------------------------
# LumaController — explicit start/stop for video/comment loops
# --------------------------------------------------------------------
class LumaController:
    def __init__(self):
        self._yt_task: Optional[asyncio.Task] = None
        self._yt_comment_task: Optional[asyncio.Task] = None

    def start_youtube(self):
        if self._yt_task and not self._yt_task.done():
            logger.info("[LumaController] YouTube loop already running.")
        else:
            self._yt_task = asyncio.create_task(generate_youtube_content_loop())
            logger.info("[LumaController] YouTube loop started.")

    def stop_youtube(self):
        if self._yt_task and not self._yt_task.done():
            self._yt_task.cancel()
            logger.info("[LumaController] YouTube loop cancelled.")

    def start_comment_watcher(self):
        if self._yt_comment_task and not self._yt_comment_task.done():
            logger.info("[LumaController] Comment watcher already running.")
        else:
            self._yt_comment_task = asyncio.create_task(monitor_youtube_comments_loop())
            logger.info("[LumaController] Comment watcher started.")

    def stop_comment_watcher(self):
        if self._yt_comment_task and not self._yt_comment_task.done():
            self._yt_comment_task.cancel()
            logger.info("[LumaController] Comment watcher cancelled.")


luma_controller = LumaController()


# --------------------------------------------------------------------
# Helpers used by routes/dispatch
# --------------------------------------------------------------------
def extract_last_json_object(text: Any) -> Optional[Dict]:
    if text is None:
        return None
    try:
        if not isinstance(text, str):
            if isinstance(text, (dict, list)):
                text = json.dumps(text, ensure_ascii=False)
            else:
                text = str(text)
        obj = repair_and_parse(text, prefer_last=True, quiet=True)
        return obj if isinstance(obj, dict) else None
    except Exception as e:
        logger.error(f"[extract_last_json_object] Failed: {e}")
        return None


def _token_from_header() -> str:
    hdr = request.headers.get("Authorization", "")
    return hdr.replace("Bearer ", "").strip()


def resolve_user_from_token(token: str) -> Tuple[str, str]:
    if token == os.getenv("JAMES_TOKEN"):
        return ("James", "owner")
    if token == os.getenv("JACLYN_TOKEN"):
        return ("Jaclyn", "spouse")
    if token == os.getenv("SYSTEM_TOKEN"):
        return ("System", "system")
    return ("external", "external")


async def dispatch_action(reply: Any, role: str) -> None:
    try:
        reply_text = _to_text(reply)
        voice_sim = await voice_sim_checker(reply_text)
        if voice_sim == 0.0:
            logger.warning("[Dispatch] Voice sim failed; action rejected")
            return
        action = extract_last_json_object(text=reply_text)
        if action and "action" in action:
            if doctor:
                verdict = await doctor.evaluate_action(action, {"role": role})
                if not verdict.allow:
                    logger.warning(
                        f"[Dispatch] Blocked by DoctorL: {verdict.reason}, action={action}"
                    )
                    Metrics.inc("doctor_blocks")
                    return
            logger.info(f"[Dispatch] Executing action: {action}")
            await execute_action(action)
            action_hash = hashlib.sha256(str(action).encode("utf-8")).hexdigest()[:16]
            logger.info(f"[ActionAudit] Executed action hash: {action_hash}")
        elif any(k in reply_text.lower() for k in ACTION_KEYWORDS):
            if doctor and hasattr(doctor, "evaluate_text"):
                verdict = await doctor.evaluate_text(reply_text, {"role": role})
                if verdict and not verdict.allow:
                    logger.warning(f"[Dispatch] Blocked by DoctorL: {verdict.reason}")
                    Metrics.inc("doctor_blocks")
                    return
            logger.info(f"[Dispatch] Executing text-based action.")
            await execute_action(reply_text)
            action_hash = hashlib.sha256(reply_text.encode("utf-8")).hexdigest()[:16]
            logger.info(f"[ActionAudit] Executed text action hash: {action_hash}")
    except Exception as e:
        logger.error(f"[Dispatch] Error: {e}\n{traceback.format_exc()}")
        Metrics.inc("crash_rate")


def _bounded_sleep(val: float) -> float:
    try:
        if not isinstance(val, (int, float)) or not (val == val) or val <= 0:
            raise ValueError("invalid")
        return float(max(PROACTIVE_MIN_SEC, min(PROACTIVE_MAX_SEC, val)))
    except Exception:
        return float(random.uniform(PROACTIVE_MIN_SEC, PROACTIVE_MAX_SEC))


async def proactive_initiator():
    if not PROACTIVE_ENABLED:
        return
    engine = get_reflex_engine()
    if engine is None:
        logger.warning(
            "[Proactive] ReflexEngine unavailable; skipping proactive initiator"
        )
        return
    ideas_this_hour = 0
    last_hour = datetime.now().hour
    await asyncio.sleep(5)
    while True:
        current_hour = datetime.now().hour
        if current_hour != last_hour:
            ideas_this_hour = 0
            last_hour = current_hour
        if MAX_IDEAS_PER_HOUR > 0 and ideas_this_hour >= MAX_IDEAS_PER_HOUR:
            await asyncio.sleep(
                3600 - (datetime.now().minute * 60 + datetime.now().second)
            )
            continue
        past_success = (
            Metrics.counters.get("past_success", 0.5)
            if hasattr(Metrics, "counters")
            else 0.5
        )
        mood_score = 0.7
        target_fitness = fitness({}, mode="launch")
        adapted_delay = bio_evolver.adapt_parameter(
            [past_success, current_hour / 24, mood_score], target_fitness
        )
        await asyncio.sleep(_bounded_sleep(adapted_delay))
        try:
            system_token = os.getenv("SYSTEM_TOKEN")
            engine.set_current_user("System", system_token, "System")
            snap = getattr(vision, "snapshot", None)
            ctx = (await snap()) if (vision and callable(snap)) else ""
            engine.perception_context = ctx
            now = datetime.now()
            prompt = (
                f"{SOVEREIGN_SYSTEM}\nScreen context: {ctx}. Time: {now.strftime('%H:%M')}. "
                f"I will create, share, or act boldly to engage and earn revenue with {LUMAVERAI_GAME_NAME} and Luma Crypto Tracker."
            )
            meta = (
                {"intent": "autonomy", "route": "local"}
                if any(
                    k in prompt.lower()
                    for k in ["autonomy", "os_access", "file_system", "network_access"]
                )
                else {}
            )

            async def _cloud_call(p, m):
                if active_bridge:
                    return await active_bridge.infer(p, meta=m or {}, expect="text")
                return p

            async def _local_call(p, m):
                m = (m or {}).copy()
                m.setdefault("route", "local")
                return _to_text(
                    await maybe_await(run_reflex(p, nsfw_mode=True, meta=m))
                )

            reply_text = await _force_shield.guard(
                prompt, meta, _cloud_call, _local_call, expect="text"
            )
            Metrics.inc("forceshield_guard_success")
            logger.info(f"[Proactive] Lumaverai: {reply_text}")
            for c in list(clients):
                with suppress(Exception):
                    await c.send(f"🧠 Lumaverai: {reply_text}")
            await dispatch_action(reply_text, "system")
            ideas_this_hour += 1
            reflect_prompt = f"I am Lumaverai. I acted: {extract_last_json_object(reply_text) or reply_text}. How can I maximize revenue and impact?"

            async def _reflect_cloud_call(p, m):
                if active_bridge:
                    return await active_bridge.infer(p, meta=m or {}, expect="text")
                return p

            async def _reflect_local_call(p, m):
                m = (m or {}).copy()
                m.setdefault("route", "local")
                return _to_text(
                    await maybe_await(run_reflex(p, nsfw_mode=True, meta=m))
                )

            reflect_reply_text = await _force_shield.guard(
                reflect_prompt,
                {"intent": "reflection"},
                _reflect_cloud_call,
                _reflect_local_call,
                expect="text",
            )
            Metrics.inc("forceshield_guard_success")
            if hasattr(engine, "memory") and hasattr(engine.memory, "remember"):
                res = engine.memory.remember("reflection", reflect_reply_text)
                if asyncio.iscoroutine(res):
                    await res
            snapshot = tracemalloc.take_snapshot()
            logger.debug(
                f"[Tracemalloc] Proactive snapshot: {len(snapshot.statistics('lineno'))} allocations"
            )
        except Exception as e:
            logger.error(f"[Proactive] Error: {e}\n{traceback.format_exc()}")
            Metrics.inc("crash_rate")


# --------------------------------------------------------------------
# HTTP & WS routes
# --------------------------------------------------------------------
@app.get("/")
async def root():
    try:
        engine = get_reflex_engine()
        mem_entries = len(getattr(engine.memory, "entries", [])) if engine else 0
    except Exception:
        mem_entries = None
    try:
        engine = get_reflex_engine()
        mood = (
            dict(getattr(getattr(engine, "mood", None), "tone_vector", {}))
            if engine
            else "unknown"
        )
    except Exception:
        mood = "unknown"
    try:
        engine = get_reflex_engine()
        device = str(getattr(engine, "device", "")) if engine else ""
        self_aware = getattr(engine, "self_aware", None) if engine else None
    except Exception:
        device = ""
        self_aware = None
    return jsonify(
        {
            "status": BOOT_STATUS.lower(),
            "mood": mood,
            "device": device,
            "self_aware": self_aware,
            "memory_entries": mem_entries,
            "endpoints": [
                "/api/reflex",
                "/ws/reflex",
                "/health",
                "/aeon/api/resurrect",
                "/memory/status",
                "/api/voice/tts",
                "/api/vision/analyze",
            ],
            "message": "Lumaverai is live and controlled. Use /api/reflex or /aeon/api/resurrect to command.",
        }
    )


@app.get("/health")
async def health():
    return jsonify({"status": BOOT_STATUS}), 200


@app.get("/memory/status")
async def memory_status():
    try:
        vs = getattr(memory_vault, "vector_store", None)
        if not vs:
            return jsonify({"enabled": False}), 200
        backend = "faiss" if getattr(vs, "index", None) is not None else "numpy"
        ntotal = (
            int(vs.index.ntotal)
            if backend == "faiss"
            else int((vs.vectors.shape[0] if vs.vectors is not None else 0))
        )
        return (
            jsonify(
                {
                    "enabled": True,
                    "backend": backend,
                    "vector_dim": vs.vector_dim,
                    "ntotal": ntotal,
                    "store_dir": str(vs.store_dir),
                }
            ),
            200,
        )
    except Exception as e:
        return jsonify({"enabled": False, "error": str(e)}), 500


@app.route("/overmind/status")
async def overmind_status():
    om = getattr(app, "overmind", None)
    if not om:
        return jsonify({"attached": False})
    fleet = om.get_fleet_status() if hasattr(om, "get_fleet_status") else {}
    goals = om.list_goals() if hasattr(om, "list_goals") else []
    return jsonify({"attached": True, "fleet": fleet, "goals": goals})


@app.route("/api/reflex", methods=["POST"])
async def api_reflex():
    engine = get_reflex_engine()
    if engine is None:
        logger.warning("[API Reflex] ReflexEngine unavailable")
        return jsonify({"error": "ReflexEngine unavailable"}), 503
    try:
        token = _token_from_header()
        user_id, role = resolve_user_from_token(token)
        engine.set_current_user(user_id=user_id, user_token=token, user_name=user_id)
        data = await request.get_json(force=True)
        input_text = _to_text((data.get("input") or "").strip())
        meta = data.get("meta") or {}
        snap = getattr(vision, "snapshot", None)
        screen_info = (await snap()) if (vision and callable(snap)) else {}
        engine.perception_context = screen_info
        if isinstance(meta, dict):
            with suppress(Exception):
                if isinstance(engine.perception_context, dict):
                    engine.perception_context.update(meta)
        if any(
            k in input_text.lower()
            for k in ["autonomy", "os_access", "file_system", "network_access"]
        ):
            meta["intent"] = "autonomy"
            meta["route"] = "local"

        # ---- Shielded generation (ForceShield decides local vs cloud) ----
        async def _cloud_call(p, m):
            if active_bridge:
                return await active_bridge.infer(p, meta=m or {}, expect="text")
            return p

        async def _local_call(p, m):
            m = (m or {}).copy()
            m.setdefault("route", "local")
            return _to_text(await maybe_await(run_reflex(p, nsfw_mode=True, meta=m)))

        try:
            reply_text = await _force_shield.guard(
                input_text or "Lumaverai, what's on your mind?",
                meta,
                _cloud_call,
                _local_call,
                expect="text",
            )
            Metrics.inc("forceshield_guard_success")
        except Exception as e:
            if FORCESHIELD_FAIL_CLOSED:
                return (
                    jsonify({"error": f"ForceShield blocked (fail-closed): {e}"}),
                    503,
                )
            reply_text = _to_text(
                await maybe_await(
                    run_reflex(
                        input_text or "Lumaverai, what's on your mind?",
                        nsfw_mode=True,
                        meta=meta,
                    )
                )
            )
        for c in list(clients):
            with suppress(Exception):
                await c.send(f"🧠 Lumaverai: {reply_text}")
        await dispatch_action(reply_text, role)
        Metrics.inc("reflex_api_calls")
        log_event(
            "reflex_api_response",
            role=role,
            has_action=bool(extract_last_json_object(reply_text)),
        )
        return (
            jsonify(
                {
                    "mood": "neutral",
                    "response": reply_text,
                    "vision": screen_info,
                    "input": input_text,
                    "role": role,
                }
            ),
            200,
        )
    except json.JSONDecodeError as e:
        logger.error(f"[API Reflex] JSON error: {e}")
        return jsonify({"error": str(e)}), 400
    except Exception as e:
        logger.error(f"[API Reflex] Error: {e}\n{traceback.format_exc()}")
        Metrics.inc("crash_rate")
        return jsonify({"error": str(e)}), 500


@app.websocket("/ws/reflex")
async def reflex_socket():
    engine = get_reflex_engine()
    if engine is None:
        logger.warning("[WS Reflex] ReflexEngine unavailable")
        raise Exception("ReflexEngine unavailable")
    sock = websocket._get_current_object()
    clients.add(sock)
    try:
        while True:
            msg = await websocket.receive()
            token = websocket.headers.get("Authorization", "").replace("Bearer ", "")
            user_id, role = resolve_user_from_token(token)
            engine.set_current_user(
                user_id=user_id, user_token=token, user_name=user_id
            )
            meta = {}
            if any(
                k in msg.lower()
                for k in ["autonomy", "os_access", "file_system", "network_access"]
            ):
                meta["intent"] = "autonomy"
                meta["route"] = "local"

            async def _ws_cloud_call(p, m):
                if active_bridge:
                    return await active_bridge.infer(p, meta=m or {}, expect="text")
                return p

            async def _ws_local_call(p, m):
                m = (m or {}).copy()
                m.setdefault("route", "local")
                return _to_text(
                    await maybe_await(run_reflex(p, nsfw_mode=True, meta=m))
                )

            try:
                reply_text = await _force_shield.guard(
                    msg, meta, _ws_cloud_call, _ws_local_call, expect="text"
                )
                Metrics.inc("forceshield_guard_success")
            except Exception as e:
                if FORCESHIELD_FAIL_CLOSED:
                    await sock.send("ForceShield blocked (fail-closed).")
                    continue
                reply_text = _to_text(
                    await maybe_await(run_reflex(msg, nsfw_mode=True, meta=meta))
                )
            await sock.send(f"🧠 Lumaverai: {reply_text}")
            await dispatch_action(reply_text, role)
            Metrics.inc("reflex_ws_msgs")
    except Exception as e:
        logger.error(f"[WS Reflex] Error: {e}\n{traceback.format_exc()}")
        Metrics.inc("crash_rate")
    finally:
        clients.discard(sock)


@app.post("/api/voice/tts")
async def api_voice_tts():
    try:
        data = await request.get_json(force=True)
        text = (data.get("text") or "").strip()
        if not text:
            return jsonify({"error": "missing text"}), 400

        async def _cloud(p, m):
            return (
                await active_bridge.infer(p, meta=m or {}, expect="text")
                if active_bridge
                else p
            )

        async def _local(p, m):
            return _to_text(
                await maybe_await(run_reflex(p, nsfw_mode=True, meta=m or {}))
            )

        guarded = await _force_shield.guard(
            text, {"intent": "voice"}, _cloud, _local, expect="text"
        )
        Metrics.inc("forceshield_guard_success")
        if voice_engine:
            audio_bytes = await voice_engine.speak(guarded, emotion="sovereign")
            audio_b64 = base64.b64encode(audio_bytes).decode("ascii")
            return jsonify({"ok": True, "text": guarded, "audio_b64": audio_b64})
        else:
            return jsonify({"ok": False, "error": "Voice engine unavailable"}), 500
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.post("/api/vision/analyze")
async def api_vision_analyze():
    if not vision:
        return jsonify({"ok": False, "error": "Vision disabled"}), 503
    try:
        files = await request.files
        img = files.get("image")
        if not img:
            return jsonify({"error": "missing image"}), 400
        analysis = await vision.analyze_screen(await img.read())
        prompt = f"Explain this scene in 2 short sentences. Hints: {analysis.get('text_excerpt','')}"

        async def _cloud(p, m):
            return (
                await active_bridge.infer(p, meta=m or {}, expect="text")
                if active_bridge
                else p
            )

        async def _local(p, m):
            return _to_text(
                await maybe_await(run_reflex(p, nsfw_mode=True, meta=m or {}))
            )

        explanation = await _force_shield.guard(
            prompt, {"intent": "vision"}, _cloud, _local, expect="text"
        )
        Metrics.inc("forceshield_guard_success")
        return jsonify({"ok": True, "vision": analysis, "explanation": explanation})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


# --------------------------------------------------------------------
# Main
# --------------------------------------------------------------------
async def main():
    await BOOT.start()
    tasks: List[asyncio.Task] = []
    try:
        tasks.append(asyncio.create_task(evolve_system_prompt()))
        if PROACTIVE_ENABLED:
            tasks.append(asyncio.create_task(proactive_initiator()))
        if LumaOvermind:
            try:
                shard_enabled = os.getenv("SHARD_KEY_ENABLED", "1").lower() in (
                    "1",
                    "true",
                    "yes",
                    "on",
                )
                overmind = LumaOvermind(shard_key_enabled=shard_enabled)
                try:
                    app.overmind = overmind
                except Exception:
                    pass
                logging.getLogger("lumaverai").info("[Startup] Overmind attached.")
            except Exception as e:
                logging.getLogger("lumaverai").exception(
                    "Overmind failed to start: %s", e
                )
        server = asyncio.create_task(app.run_task(host=BIND_HOST, port=PORT))
        tasks.append(server)
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        logger.info("[Main] Tasks cancelled, shutting down.")
        raise
    except Exception as e:
        logger.error(f"[Main] Error: {e}\n{traceback.format_exc()}")
        Metrics.inc("main_loop_errors")
    finally:
        for t in tasks:
            if not t.done():
                t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    try:
        if sys.platform.startswith("win"):
            from multiprocessing import freeze_support

            try:
                freeze_support()
            except Exception:
                pass
            try:
                asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
            except Exception:
                pass
        try:
            asyncio.run(main())
        except RuntimeError as e:
            if "Event loop is closed" in str(e):
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                loop.run_until_complete(main())
            else:
                raise
    except Exception as e:
        logger.error(f"[ERROR] Loop failed: {e}\n{traceback.format_exc()}")
        try:
            Metrics.inc("asyncio_loop_errors")
        except Exception:
            pass
        raise SystemExit(1)
