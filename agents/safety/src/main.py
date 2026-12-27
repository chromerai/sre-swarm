"""Entry point for the Safety agent."""

from safety_agent import SafetyAgent

from sre_shared.agents import runner

if __name__ == "__main__":
    runner.run_agent("safety", SafetyAgent)
