import { afterEach, describe, expect, it, vi } from "vitest";
import { act, render, screen } from "@testing-library/react";
import { StoreProvider, initialState, reducer, useStore } from "./store";
import type { Action } from "./types";

afterEach(() => {
  vi.useRealTimers();
});

describe("StoreProvider ephemeral state isolation", () => {
  it("does not re-render core consumers when toast, modal, or confetti change", () => {
    vi.useFakeTimers();

    let coreRenders = 0;
    let toastRenders = 0;
    let modalRenders = 0;
    let confettiRenders = 0;
    let dispatchRef: ((a: Action) => void) | null = null;

    function CoreConsumer() {
      coreRenders += 1;
      const { state, dispatch, envDev } = useStore();
      dispatchRef = dispatch;
      return (
        <div data-testid="core">
          {state.nav}:{state.env}:{String(envDev)}
        </div>
      );
    }

    function ToastConsumer() {
      toastRenders += 1;
      const { state } = useStore();
      return <div data-testid="toast">{state.toast ?? ""}</div>;
    }

    function ModalConsumer() {
      modalRenders += 1;
      const { state } = useStore();
      return <div data-testid="modal">{state.modal ?? ""}</div>;
    }

    function ConfettiConsumer() {
      confettiRenders += 1;
      const { state } = useStore();
      return <div data-testid="confetti">{String(state.confetti)}</div>;
    }

    render(
      <StoreProvider>
        <CoreConsumer />
        <ToastConsumer />
        <ModalConsumer />
        <ConfettiConsumer />
      </StoreProvider>,
    );

    expect(coreRenders).toBe(1);
    expect(toastRenders).toBe(1);
    expect(modalRenders).toBe(1);
    expect(confettiRenders).toBe(1);

    // Showing and auto-dismissing a toast re-renders only ToastConsumer.
    act(() => {
      dispatchRef!({ type: "toast", message: "Copied" });
    });
    expect(screen.getByTestId("toast")).toHaveTextContent("Copied");
    expect(toastRenders).toBe(2);
    expect(coreRenders).toBe(1);
    expect(modalRenders).toBe(1);
    expect(confettiRenders).toBe(1);

    act(() => {
      vi.advanceTimersByTime(2500);
    });
    expect(screen.getByTestId("toast")).toHaveTextContent("");
    expect(toastRenders).toBe(3);
    expect(coreRenders).toBe(1);
    expect(modalRenders).toBe(1);
    expect(confettiRenders).toBe(1);

    // Opening and closing a modal (with no deploy errors) re-renders only ModalConsumer.
    act(() => {
      dispatchRef!({ type: "openModal", modal: "new-agent" });
    });
    expect(screen.getByTestId("modal")).toHaveTextContent("new-agent");
    expect(modalRenders).toBe(2);
    expect(coreRenders).toBe(1);
    expect(toastRenders).toBe(3);
    expect(confettiRenders).toBe(1);

    act(() => {
      dispatchRef!({ type: "closeModal" });
    });
    expect(screen.getByTestId("modal")).toHaveTextContent("");
    expect(modalRenders).toBe(3);
    expect(coreRenders).toBe(1);
    expect(toastRenders).toBe(3);
    expect(confettiRenders).toBe(1);

    // confettiFire updates both core (nav/confettiDone) and ephemeral (confetti),
    // while confettiDone re-renders only ConfettiConsumer.
    act(() => {
      dispatchRef!({ type: "confettiFire" });
    });
    expect(screen.getByTestId("confetti")).toHaveTextContent("true");
    const coreAfterFire = coreRenders;
    const toastAfterFire = toastRenders;
    const modalAfterFire = modalRenders;
    const confettiAfterFire = confettiRenders;

    act(() => {
      dispatchRef!({ type: "confettiDone" });
    });
    expect(screen.getByTestId("confetti")).toHaveTextContent("false");
    expect(confettiRenders).toBe(confettiAfterFire + 1);
    expect(coreRenders).toBe(coreAfterFire);
    expect(toastRenders).toBe(toastAfterFire);
    expect(modalRenders).toBe(modalAfterFire);

    // Core updates still propagate normally to CoreConsumer.
    act(() => {
      dispatchRef!({ type: "setEnv", env: "dev" });
    });
    expect(screen.getByTestId("core")).toHaveTextContent("overview:dev:true");
    expect(coreRenders).toBe(coreAfterFire + 1);
  });
});

describe("shared views restored from history", () => {
  it("go and locate carry Work and Team setup, and Settings paths still win", () => {
    const base = initialState();
    for (const nav of ["work", "team"] as const) {
      expect(reducer(base, { type: "go", nav }).nav).toBe(nav);
      expect(reducer(base, { type: "locate", pathname: "/", nav }).nav).toBe(nav);
      expect(reducer(base, { type: "locate", pathname: "/settings", nav }).nav).toBe("settings");
    }
  });
});
