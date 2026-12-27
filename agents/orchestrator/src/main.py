"""Entry point for the Orchestrator agent."""

from orchestrator_agent import OrchestratorAgent

from sre_shared.agents import runner

if __name__ == "__main__":
    runner.run_agent("orchestrator", OrchestratorAgent)
