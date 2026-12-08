//  
// --------------------------------------------------------------------------
package io.github.xandoid.javapeppers.poblano.mq;


/**
 * This interface provides a common mechanism for message subscriber
 * components to be notified when a message is received.
 */
public interface MQListener {

    //***********************************************************************
    // Interface methods
    //***********************************************************************

    /**
     * Called with the text payload of each message received.
     *
     * @param message The text payload of an MQ message.
     */
    void incomingMessage(String message);

}