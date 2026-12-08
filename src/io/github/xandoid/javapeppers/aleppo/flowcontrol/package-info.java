/**
 * The flowcontrol package is a process-control layer on top of the dataflow
 * framework, for orchestrating complex work made of independent subflows.
 * <p>
 * Instead of data, a process token flows through the system: typically a
 * single token, passed through a series of steps that each run a subflow (a
 * dataflow of its own).
 * <p>
 * The package uses a database to control the process and record the outcome
 * of each step, so a flow that fails can be run again from the step that
 * failed.
 *
 * @author Gary Anderson
 */
package io.github.xandoid.javapeppers.aleppo.flowcontrol;