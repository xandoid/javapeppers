package io.github.xandoid.javapeppers.aleppo.observer;

import io.github.xandoid.javapeppers.aleppo.common.FlowNode;

public class SimpleConsoleOutput extends NullObserver {


    @Override
    public void flowEvent(FlowNode source, Object event) {
        if (event != null) {
            System.out.println(source.getClass().getSimpleName() + " : " + event.toString());
        } else {
            System.out.println(source.getClass().getSimpleName() + ": null argument received.");
        }

    }

}
