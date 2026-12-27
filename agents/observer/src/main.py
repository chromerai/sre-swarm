"""Entry point for the Observer agent."""

from observer_agent import ObserverAgent

from sre_shared.agents import runner

if __name__ == "__main__":
    runner.run_agent("observer", ObserverAgent)
