/**
 * The action package holds process steps that do something for each record,
 * typically by interacting with external systems: running a command, calling a
 * service, sending mail, executing database statements.
 * <p>
 * Most classes in this package extend
 * io.github.xandoid.javapeppers.aleppo.common.RecordProcessor. AleppoProcess
 * also lets an arbitrary AleppoRunnable be run as a step; it need only
 * implement a few methods through which the framework passes it its context.
 *
 * @author Gary Anderson
 */
package io.github.xandoid.javapeppers.aleppo.action;